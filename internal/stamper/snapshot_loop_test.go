package stamper

import (
	"context"
	"database/sql"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// seedReserved reserves n distinct CACs in one call.
func seedReserved(t *testing.T, svc *Service, batchID [32]byte, n int) {
	t.Helper()
	items := make([]Item, n)
	for i := range items {
		items[i] = cac(addr(uint16(i), 7))
	}
	if _, err := svc.Reserve(context.Background(), batchID, items); err != nil {
		t.Fatalf("reserve %d: %v", n, err)
	}
}

func waitSnapshotSeq(t *testing.T, db *sql.DB, batchID [32]byte, want int64, deadline time.Duration) {
	t.Helper()
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		if seq, _ := snapState(t, db, batchID); seq >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	seq, _ := snapState(t, db, batchID)
	t.Fatalf("batch %x snapshot_seq = %d, want >= %d", batchID[:4], seq, want)
}

func stopRun(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// 4. Run snapshots every listed batch, returns context.Canceled and leaks no
// goroutine.
func TestSnapshotRunLoop(t *testing.T) {
	db := newIssuerTestDB(t)
	b1, b2 := i32(9001), i32(9002)
	insertBatchRow(t, db, b1, 20, nil)
	insertBatchRow(t, db, b2, 20, nil)
	svc := NewService(db, Options{})
	seedReserved(t, svc, b1, 5)
	seedReserved(t, svc, b2, 4)

	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	before := runtime.NumGoroutine()
	done := make(chan error, 1)
	go func() {
		done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
			return [][32]byte{b1, b2}, nil
		}, 20*time.Millisecond)
	}()

	waitSnapshotSeq(t, db, b1, 5, 3*time.Second)
	waitSnapshotSeq(t, db, b2, 4, 3*time.Second)
	stopRun(t, cancel, done)

	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) && runtime.NumGoroutine() > before {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("goroutines = %d, want <= %d (Run leak)", got, before)
	}
}

// failingBatchSink fails PutSegment for one batch only.
type failingBatchSink struct {
	*MemorySink
	fail [32]byte
}

func (f *failingBatchSink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	if batchID == f.fail {
		return swarm.ZeroAddress, errors.New("sink: this batch fails")
	}
	return f.MemorySink.PutSegment(ctx, batchID, data)
}

// 5. One failing batch is reported but does not stop the others.
func TestSnapshotRunOnErrorDoesNotStopOthers(t *testing.T) {
	db := newIssuerTestDB(t)
	bad, good := i32(9003), i32(9004)
	insertBatchRow(t, db, bad, 20, nil)
	insertBatchRow(t, db, good, 20, nil)
	svc := NewService(db, Options{})
	seedReserved(t, svc, bad, 3)
	seedReserved(t, svc, good, 3)

	sink := &failingBatchSink{MemorySink: &MemorySink{}, fail: bad}
	var mu sync.Mutex
	errs := map[[32]byte]int{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{
		Every: 1,
		OnError: func(id [32]byte, err error) {
			mu.Lock()
			errs[id]++
			mu.Unlock()
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
			return [][32]byte{bad, good}, nil
		}, 15*time.Millisecond)
	}()

	waitSnapshotSeq(t, db, good, 3, 3*time.Second)
	// Give the bad batch at least one failed tick.
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		mu.Lock()
		n := errs[bad]
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	stopRun(t, cancel, done)

	mu.Lock()
	defer mu.Unlock()
	if errs[bad] == 0 {
		t.Fatal("OnError was never called for the failing batch")
	}
	if seq, _ := snapState(t, db, bad); seq != 0 {
		t.Fatalf("failing batch snapshot_seq = %d, want 0", seq)
	}
}

// panicBatchSink panics in PutSegment for one batch only.
type panicBatchSink struct {
	*MemorySink
	panicOn [32]byte
}

func (p *panicBatchSink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	if batchID == p.panicOn {
		panic("sink: boom")
	}
	return p.MemorySink.PutSegment(ctx, batchID, data)
}

// 6. A panic (from the batch lister or from a sink) must not kill Run.
func TestSnapshotRunPanicDoesNotKillLoop(t *testing.T) {
	t.Run("batches function panics", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{})
		sink := &MemorySink{}
		var calls int32
		sn := NewSnapshotter(svc, sink, SnapshotOptions{
			Every:   1,
			OnError: func([32]byte, error) { atomic.AddInt32(&calls, 1) },
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
				panic("list boom")
			}, 10*time.Millisecond)
		}()
		time.Sleep(60 * time.Millisecond)
		stopRun(t, cancel, done)
		if atomic.LoadInt32(&calls) == 0 {
			t.Fatal("OnError was never called for the panicking lister")
		}
	})

	t.Run("sink panics for one batch", func(t *testing.T) {
		db := newIssuerTestDB(t)
		bad, good := i32(9005), i32(9006)
		insertBatchRow(t, db, bad, 20, nil)
		insertBatchRow(t, db, good, 20, nil)
		svc := NewService(db, Options{})
		seedReserved(t, svc, bad, 2)
		seedReserved(t, svc, good, 2)
		sink := &panicBatchSink{MemorySink: &MemorySink{}, panicOn: bad}
		sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
				return [][32]byte{bad, good}, nil
			}, 15*time.Millisecond)
		}()
		waitSnapshotSeq(t, db, good, 2, 3*time.Second)
		stopRun(t, cancel, done)
	})
}

// blockingSink blocks in PutSegment until released, signalling on enter.
type blockingSink struct {
	*MemorySink
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingSink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
	case <-ctx.Done():
		return swarm.ZeroAddress, ctx.Err()
	}
	return b.MemorySink.PutSegment(ctx, batchID, data)
}

// 7. Reserve is never blocked by a running Run whose sink put is blocked.
func TestSnapshotRunDoesNotBlockReserve(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(9007)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	seedReserved(t, svc, batchID, 3)

	sink := &blockingSink{
		MemorySink: &MemorySink{},
		entered:    make(chan struct{}),
		release:    make(chan struct{}),
	}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
			return [][32]byte{batchID}, nil
		}, 10*time.Millisecond)
	}()

	select {
	case <-sink.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot PutSegment was never entered")
	}

	resCh := make(chan error, 1)
	go func() {
		_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(700, 1))})
		resCh <- err
	}()
	select {
	case err := <-resCh:
		if err != nil {
			t.Fatalf("Reserve while snapshot put blocked: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Reserve blocked by a snapshot PutSegment")
	}

	close(sink.release)
	stopRun(t, cancel, done)
}

// 8. CompactEvery shortens the chain and the compacted chain still restores to
// the database.
func TestSnapshotRunCompacts(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(9008)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	seedReserved(t, svc, batchID, 12)

	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{
		Every:                 1,
		MaxSegmentEntries:     2,
		CompactSegmentEntries: 64,
		CompactEvery:          1,
	})

	// Build the many-segment chain BEFORE the loop starts, so the "initial"
	// length is deterministic (a loop that snapshots and compacts on adjacent
	// ticks could otherwise be observed already compacted).
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatal(err)
	}
	initial := len(chainSegments(t, ctx, sink, batchID))
	if initial < 2 {
		t.Fatalf("initial chain has %d segments, want > 1", initial)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- sn.Run(runCtx, func(context.Context) ([][32]byte, error) {
			return [][32]byte{batchID}, nil
		}, 10*time.Millisecond)
	}()

	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		if len(chainSegments(t, ctx, sink, batchID)) < initial {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	after := len(chainSegments(t, ctx, sink, batchID))
	if after >= initial {
		t.Fatalf("chain not compacted: %d -> %d segments", initial, after)
	}
	stopRun(t, cancel, done)

	db2 := newIssuerTestDB(t)
	insertBatchRow(t, db2, batchID, 20, nil)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore compacted chain: %v", err)
	}
	orig := readRestoreRows(t, db, batchID)
	restored := readRestoreRows(t, db2, batchID)
	if len(orig) != len(restored) {
		t.Fatalf("restored rows = %d, want %d", len(restored), len(orig))
	}
	for i := range orig {
		o, r := orig[i], restored[i]
		if o.seq != r.seq || o.addr != r.addr || o.bucket != r.bucket || o.idx != r.idx {
			t.Fatalf("row %d: restored %+v, original %+v", i, r, o)
		}
	}
}

// TestSnapshotRunSuppressesLoopContextCancellation proves a normal shutdown does
// not report an error through OnError: cancellation returned by the lister or by
// an in-flight SnapshotBatch after the loop context ended is not a failure,
// while an independent cancellation-like dependency error is still reported
// while the loop context is live.
func TestSnapshotRunSuppressesLoopContextCancellation(t *testing.T) {
	t.Run("lister cancellation", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{})
		var calls int32
		sn := NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{
			Every:   1,
			OnError: func([32]byte, error) { atomic.AddInt32(&calls, 1) },
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		entered := make(chan struct{})
		var once sync.Once
		done := make(chan error, 1)
		go func() {
			done <- sn.Run(ctx, func(c context.Context) ([][32]byte, error) {
				once.Do(func() { close(entered) })
				<-c.Done()
				return nil, c.Err()
			}, 5*time.Millisecond)
		}()
		<-entered
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&calls); got != 0 {
			t.Fatalf("OnError called %d times during a clean shutdown, want 0", got)
		}
	})

	t.Run("in-flight snapshot cancellation", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchID := i32(9401)
		insertBatchRow(t, db, batchID, 20, nil)
		seedItems(t, db, batchID, 2)
		svc := NewService(db, Options{})
		sink := &blockingSink{
			MemorySink: &MemorySink{},
			entered:    make(chan struct{}),
			release:    make(chan struct{}),
		}
		var calls int32
		sn := NewSnapshotter(svc, sink, SnapshotOptions{
			Every:   1,
			OnError: func([32]byte, error) { atomic.AddInt32(&calls, 1) },
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
				return [][32]byte{batchID}, nil
			}, 5*time.Millisecond)
		}()
		select {
		case <-sink.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("snapshot PutSegment was never entered")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if got := atomic.LoadInt32(&calls); got != 0 {
			t.Fatalf("OnError called %d times for an in-flight cancel, want 0", got)
		}
	})

	t.Run("independent dependency cancellation is reported", func(t *testing.T) {
		db := newIssuerTestDB(t)
		svc := NewService(db, Options{})
		var calls int32
		sn := NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{
			Every:   1,
			OnError: func([32]byte, error) { atomic.AddInt32(&calls, 1) },
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- sn.Run(ctx, func(context.Context) ([][32]byte, error) {
				return nil, errors.Join(errors.New("dependency down"), context.Canceled)
			}, 5*time.Millisecond)
		}()
		end := time.Now().Add(3 * time.Second)
		for atomic.LoadInt32(&calls) == 0 && time.Now().Before(end) {
			time.Sleep(2 * time.Millisecond)
		}
		if atomic.LoadInt32(&calls) == 0 {
			cancel()
			<-done
			t.Fatal("an independent cancellation-like dependency error was suppressed while the loop context was live")
		}
		cancel()
		<-done
	})
}

// An idle snapshotted batch costs one head read, not one per tick.
func TestIdleBatchReadsHeadOnce(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9303)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	svc := NewService(db, Options{})
	sink := &headCountSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatal(err)
	}
	// The initial write reads the head once to reconcile and once more to
	// revalidate it immediately before its first (root, absent-head) publish
	// (SnapshotBatch's TOCTOU invariant). The idle calls that follow must not
	// read per tick, so measure only them.
	sink.reads.Store(0)
	for i := 0; i < 10; i++ {
		if _, err := sn.SnapshotBatch(ctx, batchID, false); err != nil {
			t.Fatal(err)
		}
	}
	if got := sink.reads.Load(); got > 1 {
		t.Fatalf("ReadHead calls over 10 idle snapshots = %d, want at most 1", got)
	}
}

type headCountSink struct {
	*MemorySink
	reads atomic.Int32
}

func (h *headCountSink) ReadHead(ctx context.Context, id [32]byte) (swarm.Address, bool, error) {
	h.reads.Add(1)
	return h.MemorySink.ReadHead(ctx, id)
}
