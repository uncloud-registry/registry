package controlplane

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// TestStoreWriteGateSerializesWriters proves the gate serialises withWriteTx:
// no two callback bodies ever run concurrently.
func TestStoreWriteGateSerializesWriters(t *testing.T) {
	store := newFileBackedProvisioningStore(t)
	gate := &sync.Mutex{}
	store.WriteGate = gate

	const n = 16
	var inFlight, maxInFlight int64
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- store.withWriteTx(context.Background(), func(ctx context.Context, c *sql.Conn) error {
				cur := atomic.AddInt64(&inFlight, 1)
				for {
					old := atomic.LoadInt64(&maxInFlight)
					if cur <= old || atomic.CompareAndSwapInt64(&maxInFlight, old, cur) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				atomic.AddInt64(&inFlight, -1)
				return nil
			})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("withWriteTx: %v", err)
		}
	}
	if got := atomic.LoadInt64(&maxInFlight); got != 1 {
		t.Fatalf("max in-flight write transactions = %d, want 1 (gate not serialising)", got)
	}
}

// TestStoreWriteTxWaitsOnGate deterministically proves withWriteTx uses the
// gate: while the gate is held, a withWriteTx call cannot run its body. The
// in-flight counter test above cannot detect a missing gate because SQLite's
// own BEGIN IMMEDIATE already serialises transaction bodies.
func TestStoreWriteTxWaitsOnGate(t *testing.T) {
	store := newFileBackedProvisioningStore(t)
	gate := &sync.Mutex{}
	store.WriteGate = gate

	gate.Lock()
	locked := true
	defer func() {
		if locked {
			gate.Unlock()
		}
	}()

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- store.withWriteTx(context.Background(), func(ctx context.Context, c *sql.Conn) error {
			close(started)
			return nil
		})
	}()

	select {
	case <-started:
		t.Fatal("withWriteTx ran while the gate was held (gate not used)")
	case err := <-done:
		t.Fatalf("withWriteTx returned while the gate was held: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	gate.Unlock()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("withWriteTx after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("withWriteTx did not complete after the gate was released")
	}
}

// TestStoreWriteGatePanicReleases proves a panic inside a withWriteTx callback
// still releases the gate: the next caller succeeds and the mutex is free.
func TestStoreWriteGatePanicReleases(t *testing.T) {
	store := newFileBackedProvisioningStore(t)
	gate := &sync.Mutex{}
	store.WriteGate = gate

	func() {
		defer func() { _ = recover() }()
		_ = store.withWriteTx(context.Background(), func(ctx context.Context, c *sql.Conn) error {
			panic("injected panic")
		})
		t.Fatal("withWriteTx must propagate the panic")
	}()

	if !gate.TryLock() {
		t.Fatal("panic left the gate locked")
	}
	gate.Unlock()

	if err := store.withWriteTx(context.Background(), func(ctx context.Context, c *sql.Conn) error {
		return nil
	}); err != nil {
		t.Fatalf("a following call must succeed after a panic: %v", err)
	}
}

// TestStampManySharesStoreGate proves the stamper uses the SAME gate instance
// as the store: while the store's gate is held, StampMany blocks.
func TestStampManySharesStoreGate(t *testing.T) {
	w := newStampWorld(t)
	batchID := e32(80)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)
	a := bucketAddr(7, 1)

	w.gate.Lock()
	locked := true
	defer func() {
		if locked {
			w.gate.Unlock()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, err := w.stamper.StampMany(context.Background(), w.registry.ID, batchID, []stamper.Item{{Addr: a, ID: a}})
		done <- err
	}()

	select {
	case err := <-done:
		t.Fatalf("StampMany completed while the store gate was held: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	w.gate.Unlock()
	locked = false
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StampMany after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StampMany did not complete after the gate was released")
	}
}

// TestStampAndControlPlaneWritesNoLockError runs control-plane write
// transactions and stamp reservations concurrently on one database through the
// shared gate: neither side may hit a "database is locked" error.
func TestStampAndControlPlaneWritesNoLockError(t *testing.T) {
	w := newStampWorld(t)
	ctx := context.Background()
	batchID := e32(81)
	insertStampBatch(t, w.store.DB, batchID, w.registry.ID, 20, nil)

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, 2*n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			a := bucketAddr(uint16(1000+i), 1)
			_, err := w.stamper.StampMany(ctx, w.registry.ID, batchID, []stamper.Item{{Addr: a, ID: a}})
			errs <- err
		}(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- w.store.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
				_, err := c.ExecContext(ctx, `update registries set anonymous_pull = anonymous_pull where id = ?`, w.registry.ID)
				return err
			})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "database is locked") {
				t.Fatalf("write lock contention through the shared gate: %v", err)
			}
			t.Fatalf("concurrent write failed: %v", err)
		}
	}
}
