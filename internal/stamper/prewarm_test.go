package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// seedBatchRows inserts n reservation rows into batchID, one per bucket 0..n-1
// at idx 0, with seq 1..n. A depth-20 batch has 65536 buckets and 16 slots each,
// so n well under 65536 keeps every (bucket, idx) unique.
func seedBatchRows(t *testing.T, db *sql.DB, batchID [32]byte, n int) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, 0)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		a := addr(uint16(i-1), 0)
		id := i32(i)
		if _, err := stmt.Exec(batchID[:], i, id[:], a[:], i-1); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// warmUntilOf reads batchID's cached warmUntil, or the zero time when no state
// is cached. It never holds s.mu and st.mu at once.
func warmUntilOf(s *Service, batchID [32]byte) time.Time {
	s.mu.Lock()
	st := s.states[batchID]
	s.mu.Unlock()
	if st == nil {
		return time.Time{}
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.warmUntil
}

// assertContiguousIndexes checks that every bucket in the batch holds exactly
// indexes 0..count-1 with no gaps or duplicates.
func assertContiguousIndexes(t *testing.T, db *sql.DB, batchID [32]byte) {
	t.Helper()
	rows, err := db.Query(`select bucket, idx from stamp_items where batch_id = ?`, batchID[:])
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	byBucket := map[int64][]int64{}
	for rows.Next() {
		var b, idx int64
		if err := rows.Scan(&b, &idx); err != nil {
			t.Fatal(err)
		}
		byBucket[b] = append(byBucket[b], idx)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for b, idxs := range byBucket {
		sort.Slice(idxs, func(i, j int) bool { return idxs[i] < idxs[j] })
		for i, idx := range idxs {
			if idx != int64(i) {
				t.Fatalf("bucket %d indexes not 0..n-1: %v", b, idxs)
			}
		}
	}
}

// 1. After Prewarm the first Reserve does not reload; cold it loads exactly once.
func TestPrewarmSkipsReloadOnFirstReserve(t *testing.T) {
	ctx := context.Background()

	db := newIssuerTestDB(t)
	batchID := i32(900)
	insertBatchRow(t, db, batchID, 20, nil)
	seedBatchRows(t, db, batchID, 600)

	svc := NewService(db, Options{})
	if _, err := svc.Prewarm(ctx); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	afterPrewarm := svc.loadCount()
	if afterPrewarm == 0 {
		t.Fatal("Prewarm did not load the batch")
	}
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(5000, 1))}); err != nil {
		t.Fatalf("Reserve after Prewarm: %v", err)
	}
	if got := svc.loadCount(); got != afterPrewarm {
		t.Fatalf("Reserve after Prewarm reloaded: count %d -> %d", afterPrewarm, got)
	}

	// Control: with no Prewarm, the first Reserve cold-loads exactly once.
	db2 := newIssuerTestDB(t)
	batch2 := i32(901)
	insertBatchRow(t, db2, batch2, 20, nil)
	seedBatchRows(t, db2, batch2, 600)
	svc2 := NewService(db2, Options{})
	if _, err := svc2.Reserve(ctx, batch2, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("control Reserve: %v", err)
	}
	if got := svc2.loadCount(); got != 1 {
		t.Fatalf("cold Reserve load count = %d, want 1", got)
	}
}

// 2. Prewarm skips expired batches and warms NULL/future ones; counts match.
func TestPrewarmSkipsExpiredAndCounts(t *testing.T) {
	db := newIssuerTestDB(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	past := base.Add(-time.Hour)
	future := base.Add(time.Hour)

	live := i32(910)
	fut := i32(911)
	dead := i32(912)
	insertBatchRow(t, db, live, 20, nil)
	insertBatchRow(t, db, fut, 20, &future)
	insertBatchRow(t, db, dead, 20, &past)
	seedBatchRows(t, db, live, 3)
	seedBatchRows(t, db, fut, 4)
	seedBatchRows(t, db, dead, 5)

	svc := NewService(db, Options{Now: func() time.Time { return base }})
	res, err := svc.Prewarm(context.Background())
	if err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	if res.Batches != 2 {
		t.Fatalf("Batches = %d, want 2", res.Batches)
	}
	if res.Rows != 7 {
		t.Fatalf("Rows = %d, want 7", res.Rows)
	}
	if res.Failed != 0 {
		t.Fatalf("Failed = %d, want 0", res.Failed)
	}
	if hasState(svc, dead) {
		t.Fatal("expired batch was loaded")
	}
	if !hasState(svc, live) || !hasState(svc, fut) {
		t.Fatal("non-expired batches were not loaded")
	}
	if got := svc.loadCount(); got != 2 {
		t.Fatalf("loads = %d, want 2", got)
	}
}

// 3. One corrupt batch fails without stopping the others; error names the batch.
func TestPrewarmCorruptBatchFailedButOthersWarmed(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	good1 := i32(920)
	bad := i32(921)
	good2 := i32(922)
	insertBatchRow(t, db, good1, 20, nil)
	insertBatchRow(t, db, bad, 20, nil)
	insertBatchRow(t, db, good2, 20, nil)
	seedBatchRows(t, db, good1, 2)
	seedBatchRows(t, db, good2, 3)
	// idx 99 is beyond the depth-20/bucket-16 upper bound of 16.
	insertItemRow(t, db, bad, 1, i32(1), addr(0, 1), 0, 99)

	svc := NewService(db, Options{})
	res, err := svc.Prewarm(ctx)
	if err == nil {
		t.Fatal("Prewarm returned nil error, want a corrupt-batch error")
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%x", bad)) {
		t.Fatalf("error %q does not name corrupt batch %x", err, bad)
	}
	if res.Failed != 1 {
		t.Fatalf("Failed = %d, want 1", res.Failed)
	}
	if res.Batches != 2 {
		t.Fatalf("Batches = %d, want 2", res.Batches)
	}
	if !hasState(svc, good1) || !hasState(svc, good2) {
		t.Fatal("a sibling failure blocked the other batches")
	}
	if hasState(svc, bad) {
		t.Fatal("corrupt batch left a trusted cache")
	}
	if _, rerr := svc.Reserve(ctx, bad, []Item{cac(addr(0, 2))}); rerr == nil {
		t.Fatal("Reserve on the corrupt batch succeeded, want an error")
	}
}

// 4. A cancelled Prewarm returns ctx.Err() and leaves a state a Reserve can trust.
func TestPrewarmCancelledLeavesUsableState(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(930)
	insertBatchRow(t, db, batchID, 20, nil)
	seedBatchRows(t, db, batchID, 4)
	svc := NewService(db, Options{})

	t.Run("before", func(t *testing.T) {
		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := svc.Prewarm(cctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prewarm with cancelled ctx: got %v, want context.Canceled", err)
		}
	})

	// Cancelled AFTER the last load completed: the load itself succeeded, so only
	// the end-of-run context check can report it. Deterministic, unlike a cancel
	// during the load (whether the driver notices depends on timing).
	t.Run("after the last load", func(t *testing.T) {
		cctx, cancel := context.WithCancel(context.Background())
		svc.prewarmHook = func() func() { return cancel }
		defer func() { svc.prewarmHook = nil }()
		if _, err := svc.Prewarm(cctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prewarm cancelled after its last load: got %v, want context.Canceled", err)
		}
	})

	t.Run("during", func(t *testing.T) {
		cctx, cancel := context.WithCancel(context.Background())
		var once sync.Once
		svc.prewarmHook = func() func() {
			once.Do(cancel)
			return nil
		}
		defer func() { svc.prewarmHook = nil }()
		if _, err := svc.Prewarm(cctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Prewarm cancelled mid-load: got %v, want context.Canceled", err)
		}
	})

	res, err := svc.Reserve(context.Background(), batchID, []Item{{Addr: addr(0, 9), ID: i32(999)}})
	if err != nil {
		t.Fatalf("Reserve after cancelled Prewarm: %v", err)
	}
	if res[0].Reused || res[0].Seq != 5 || res[0].Index != 1 {
		t.Fatalf("reservation = %+v, want new seq 5 idx 1", res[0])
	}
}

// 5. KeepWarm protects a recently stamped or prewarmed batch from idle eviction.
func TestKeepWarmEviction(t *testing.T) {
	db := newIssuerTestDB(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clk := base
	svc := NewService(db, Options{
		Now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return clk },
		IdleEvict: 10 * time.Minute,
	})
	ctx := context.Background()

	stamped := i32(940)
	prewarmed := i32(941)
	other := i32(942)
	insertBatchRow(t, db, prewarmed, 20, nil)
	insertBatchRow(t, db, other, 20, nil)
	seedBatchRows(t, db, prewarmed, 3)

	if _, err := svc.Prewarm(ctx); err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	if !hasState(svc, prewarmed) {
		t.Fatal("prewarmed batch not resident")
	}
	// Inserted after Prewarm so its warmUntil can only come from the successful
	// reserve commit below, isolating the post-commit extension.
	insertBatchRow(t, db, stamped, 20, nil)
	if _, err := svc.Reserve(ctx, stamped, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("stamp: %v", err)
	}

	// 11 minutes: idle past IdleEvict but inside KeepWarm, so both stay.
	clk = base.Add(11 * time.Minute)
	if _, err := svc.Reserve(ctx, other, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("other 11m: %v", err)
	}
	if !hasState(svc, stamped) {
		t.Fatal("stamped batch evicted inside KeepWarm")
	}
	if !hasState(svc, prewarmed) {
		t.Fatal("prewarmed batch evicted inside KeepWarm")
	}

	// 23 hours: the never-stamped prewarmed batch is still resident.
	clk = base.Add(23 * time.Hour)
	if _, err := svc.Reserve(ctx, other, []Item{cac(addr(0, 2))}); err != nil {
		t.Fatalf("other 23h: %v", err)
	}
	if !hasState(svc, prewarmed) {
		t.Fatal("prewarmed batch evicted before 24h")
	}

	// Past 24 hours: both are evicted by idleness.
	clk = base.Add(24*time.Hour + time.Minute)
	if _, err := svc.Reserve(ctx, other, []Item{cac(addr(0, 3))}); err != nil {
		t.Fatalf("other 24h: %v", err)
	}
	if hasState(svc, prewarmed) {
		t.Fatal("prewarmed batch survived past 24h")
	}
	if hasState(svc, stamped) {
		t.Fatal("stamped batch survived past 24h")
	}
}

// 5b. A negative KeepWarm disables the protection: the old idle behaviour.
func TestKeepWarmNegativeOldEviction(t *testing.T) {
	db := newIssuerTestDB(t)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clk := base
	svc := NewService(db, Options{
		Now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return clk },
		IdleEvict: 10 * time.Minute,
		KeepWarm:  -1,
	})
	ctx := context.Background()

	a := i32(950)
	b := i32(951)
	insertBatchRow(t, db, a, 20, nil)
	insertBatchRow(t, db, b, 20, nil)
	if _, err := svc.Reserve(ctx, a, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("stamp a: %v", err)
	}
	clk = base.Add(11 * time.Minute)
	if _, err := svc.Reserve(ctx, b, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("stamp b: %v", err)
	}
	if hasState(svc, a) {
		t.Fatal("negative KeepWarm did not restore idle eviction")
	}
}

// 5c. A refused reserve must not extend warmUntil.
func TestRefusedReserveDoesNotExtendWarmUntil(t *testing.T) {
	ctx := context.Background()

	t.Run("bucket-full", func(t *testing.T) {
		db := newIssuerTestDB(t)
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		clk := base
		svc := NewService(db, Options{
			Now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return clk },
			IdleEvict: time.Minute,
		})
		batchID := i32(960)
		insertBatchRow(t, db, batchID, 20, nil)
		// A depth-20 batch has 16 slots per bucket: fill bucket 0 exactly.
		items := make([]Item, 16)
		for i := range items {
			items[i] = cac(addr(0, uint16(i+1)))
		}
		if _, err := svc.Reserve(ctx, batchID, items); err != nil {
			t.Fatalf("fill bucket: %v", err)
		}
		before := warmUntilOf(svc, batchID)
		if before.IsZero() {
			t.Fatal("successful reserve did not set warmUntil")
		}
		clk = base.Add(2 * time.Minute)
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(0, 100))}); !errors.Is(err, ErrBucketFull) {
			t.Fatalf("got %v, want ErrBucketFull", err)
		}
		if after := warmUntilOf(svc, batchID); !after.Equal(before) {
			t.Fatalf("refused reserve extended warmUntil: %v -> %v", before, after)
		}
	})

	t.Run("expired", func(t *testing.T) {
		db := newIssuerTestDB(t)
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		clk := base
		svc := NewService(db, Options{
			Now:       func() time.Time { mu.Lock(); defer mu.Unlock(); return clk },
			IdleEvict: time.Minute,
		})
		batchID := i32(961)
		expires := base.Add(time.Hour)
		insertBatchRow(t, db, batchID, 20, &expires)
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); err != nil {
			t.Fatalf("stamp: %v", err)
		}
		before := warmUntilOf(svc, batchID)
		clk = base.Add(2 * time.Hour)
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 2))}); !errors.Is(err, ErrBatchExpired) {
			t.Fatalf("got %v, want ErrBatchExpired", err)
		}
		if after := warmUntilOf(svc, batchID); !after.Equal(before) {
			t.Fatalf("expired reserve extended warmUntil: %v -> %v", before, after)
		}
	})
}

// 6. Prewarm concurrent with Reserve on one batch: no deadlock, unique
// contiguous indexes.
func TestPrewarmConcurrentWithReserve(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	batchID := i32(970)
	insertBatchRow(t, db, batchID, 20, nil)
	seedBatchRows(t, db, batchID, 500)
	svc := NewService(db, Options{})

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		if _, err := svc.Prewarm(ctx); err != nil {
			t.Errorf("Prewarm: %v", err)
		}
	}()
	for g := 0; g < 2; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(uint16(1000+g*1000+i), 1))}); err != nil {
					t.Errorf("Reserve: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	assertContiguousIndexes(t, db, batchID)
}

// 7. Prewarm loads one batch at a time: at most one load is ever in flight.
func TestPrewarmSequentialLoads(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	const n = 12
	for i := 0; i < n; i++ {
		id := i32(1000 + i)
		insertBatchRow(t, db, id, 20, nil)
		seedBatchRows(t, db, id, 50)
	}

	svc := NewService(db, Options{})
	var active, maxActive int32
	svc.prewarmHook = func() func() {
		cur := atomic.AddInt32(&active, 1)
		for {
			m := atomic.LoadInt32(&maxActive)
			if cur <= m || atomic.CompareAndSwapInt32(&maxActive, m, cur) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		return func() { atomic.AddInt32(&active, -1) }
	}

	res, err := svc.Prewarm(ctx)
	if err != nil {
		t.Fatalf("Prewarm: %v", err)
	}
	if res.Batches != n {
		t.Fatalf("Batches = %d, want %d", res.Batches, n)
	}
	if res.Rows != n*50 {
		t.Fatalf("Rows = %d, want %d", res.Rows, n*50)
	}
	if res.Failed != 0 {
		t.Fatalf("Failed = %d, want 0", res.Failed)
	}
	if m := atomic.LoadInt32(&maxActive); m != 1 {
		t.Fatalf("max concurrent loads = %d, want 1", m)
	}
}

// A batch row whose expires_at cannot be parsed is that batch's failure only:
// every other batch still warms.
func TestPrewarmMalformedExpiryDoesNotBlockOthers(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	good1, bad, good2 := i32(9401), i32(9402), i32(9403)
	insertBatchRow(t, db, good1, 20, nil)
	insertBatchRow(t, db, good2, 20, nil)
	insertBatchRow(t, db, bad, 20, nil)
	if _, err := db.Exec(`update stamp_batches set expires_at = 'not-a-time' where batch_id = ?`, bad[:]); err != nil {
		t.Fatal(err)
	}
	seedItems(t, db, good1, 3)
	svc := NewService(db, Options{})
	res, err := svc.Prewarm(ctx)
	if err == nil {
		t.Fatal("want an error naming the malformed batch")
	}
	if res.Batches != 2 || res.Failed != 1 {
		t.Fatalf("Batches=%d Failed=%d, want 2 and 1", res.Batches, res.Failed)
	}
	before := svc.loadCount()
	if _, err := svc.Reserve(ctx, good1, []Item{cac(addr(7, 9))}); err != nil {
		t.Fatal(err)
	}
	if svc.loadCount() != before {
		t.Fatal("the good batch was not warmed")
	}
}

// Prewarm is a read: it must not take the shared write gate, so a gated writer
// is never stalled by a slow load. The gate is held for the whole Prewarm.
func TestPrewarmDoesNotTakeTheWriteGate(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	id := i32(9404)
	insertBatchRow(t, db, id, 20, nil)
	seedItems(t, db, id, 50)
	var gate sync.Mutex
	svc := NewService(db, Options{WriteGate: &gate})
	gate.Lock() // a "gated writer" holds the gate throughout
	done := make(chan error, 1)
	go func() { _, err := svc.Prewarm(ctx); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		gate.Unlock()
		t.Fatal("Prewarm blocked on the write gate")
	}
	gate.Unlock()
}

// A prewarmed EMPTY batch whose sink already holds a head still needs a restore.
func TestPrewarmedEmptyBatchStillGuarded(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	id := i32(9405)
	insertBatchRow(t, db, id, 20, nil)
	sink := &MemorySink{}
	if err := sink.PublishHead(ctx, id, testSwarmAddr(3)); err != nil {
		t.Fatal(err)
	}
	svc := NewService(db, Options{Heads: sink})
	if _, err := svc.Prewarm(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Reserve(ctx, id, []Item{cac(addr(1, 1))}); !errors.Is(err, ErrRestoreRequired) {
		t.Fatalf("Reserve = %v, want ErrRestoreRequired after prewarming an empty batch", err)
	}
}

// Forced overlap: Reserve on a batch is attempted while Prewarm is INSIDE the
// load of that same batch; it must wait for the batch mutex and then see
// contiguous, unique indexes.
func TestPrewarmForcedOverlapWithReserve(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	id := i32(9406)
	insertBatchRow(t, db, id, 20, nil)
	seedItems(t, db, id, 20)
	svc := NewService(db, Options{})
	inLoad, release := make(chan struct{}), make(chan struct{})
	svc.prewarmHook = func() func() {
		close(inLoad)
		<-release
		return nil
	}
	pdone := make(chan error, 1)
	go func() { _, err := svc.Prewarm(ctx); pdone <- err }()
	<-inLoad
	rdone := make(chan error, 1)
	var got []Reservation
	go func() {
		r, err := svc.Reserve(ctx, id, []Item{cac(addr(2, 100)), cac(addr(2, 101))})
		got = r
		rdone <- err
	}()
	select {
	case <-rdone:
		t.Fatal("Reserve did not wait for the batch mutex held by the load")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	for _, c := range []chan error{pdone, rdone} {
		select {
		case err := <-c:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("deadlock")
		}
	}
	if len(got) != 2 || got[1].Seq != got[0].Seq+1 {
		t.Fatalf("reservations %+v are not contiguous", got)
	}
}
