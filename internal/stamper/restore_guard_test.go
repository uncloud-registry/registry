package stamper

import (
	"context"
	"database/sql"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// guardSink counts ReadHead calls and can be told to fail them, so a test can
// prove Reserve consults the head at most once and fails closed when it cannot.
type guardSink struct {
	*MemorySink
	reads   int32
	readErr error
}

func (g *guardSink) ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error) {
	atomic.AddInt32(&g.reads, 1)
	if g.readErr != nil {
		return swarm.ZeroAddress, false, g.readErr
	}
	return g.MemorySink.ReadHead(ctx, batchID)
}

// (a) Empty DB + a sink that already holds a head: Reserve and StampMany are
// refused with ErrRestoreRequired and write nothing.
func TestReserveGuardEmptyBatchWithHead(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9101)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)

	sink := &MemorySink{}
	if err := sink.PublishHead(ctx, batchID, testSwarmAddr(7)); err != nil {
		t.Fatalf("publish head: %v", err)
	}
	svc := NewService(db, Options{Heads: sink})

	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); !errors.Is(err, ErrRestoreRequired) {
		t.Fatalf("Reserve error = %v, want ErrRestoreRequired", err)
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("Reserve wrote %d rows, want 0", n)
	}

	// StampMany shares reserveCore via reserveStamped.
	svc2 := NewService(db, Options{Heads: sink, Keys: newFakeKeySource(t)})
	if _, err := svc2.StampMany(ctx, 1, batchID, []Item{cac(addr(1, 2))}); !errors.Is(err, ErrRestoreRequired) {
		t.Fatalf("StampMany error = %v, want ErrRestoreRequired", err)
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("StampMany wrote %d rows, want 0", n)
	}
}

// (b) A fresh batch and an empty sink reserve and snapshot normally: there is no
// head yet, so the root guard must not fire.
func TestReserveGuardFreshBatchNoHead(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9102)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)

	sink := &MemorySink{}
	svc := NewService(db, Options{Heads: sink})
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if n := countRows(t, db, batchID); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}

	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	res, err := sn.SnapshotBatch(ctx, batchID, true)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if res.Segments != 1 || res.Entries != 1 {
		t.Fatalf("result = %+v, want one segment with one entry", res)
	}
	if _, ok, _ := sink.ReadHead(ctx, batchID); !ok {
		t.Fatal("snapshot published no head")
	}
}

// (c) RestoreBatch still works without calling Reserve, and the restored Service
// then reserves fine with counters at or above the original plus the margin.
func TestReserveGuardAfterRestore(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9103)
	const depth = 20

	rng := rand.New(rand.NewSource(7))
	items := buildRestoreItems(rng, 300, 0)
	sink := snapshotInto(t, batchID, depth, items)

	head, ok, err := sink.ReadHead(ctx, batchID)
	if err != nil || !ok {
		t.Fatalf("read head = (%v, %v)", ok, err)
	}
	segs, err := WalkChain(ctx, sink, batchID, head, 0, 0)
	if err != nil {
		t.Fatalf("walk chain: %v", err)
	}
	replay, err := ReplayChain(segs, 16, depth)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	var bucket uint32
	found := false
	for b, c := range replay.Counts {
		if c > 0 {
			bucket, found = uint32(b), true
			break
		}
	}
	if !found {
		t.Fatal("no occupied bucket in the source chain")
	}

	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, depth, nil)
	svc := NewService(db, Options{Heads: sink})
	if _, err := svc.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore: %v", err)
	}

	res, err := svc.Reserve(ctx, batchID, []Item{cac(addr(uint16(bucket), 111))})
	if err != nil {
		t.Fatalf("Reserve after restore: %v", err)
	}
	want := replay.Counts[bucket] + 3
	if res[0].Index < want {
		t.Fatalf("idx = %d, want >= %d (original %d + margin 3)", res[0].Index, want, replay.Counts[bucket])
	}
}

// (d) A restore that fails at COMMIT leaves the DB empty while the sink head
// survives: Reserve must refuse it with ErrRestoreRequired. This is the
// original blocker.
func TestReserveGuardFailedRestore(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9104)
	const depth = 20

	rng := rand.New(rand.NewSource(11))
	items := buildRestoreItems(rng, 400, 0)
	sink := snapshotInto(t, batchID, depth, items)

	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, depth, nil)
	svc := NewService(db, Options{Heads: sink})
	svc.commitHook = func(*sql.Conn) error { return errors.New("simulated crash before commit") }
	if _, err := svc.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err == nil {
		t.Fatal("want the simulated restore failure")
	}
	svc.commitHook = nil
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("failed restore left %d rows, want 0", n)
	}

	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); !errors.Is(err, ErrRestoreRequired) {
		t.Fatalf("Reserve error = %v, want ErrRestoreRequired", err)
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("Reserve after failed restore wrote %d rows, want 0", n)
	}
}

// (e) The first-snapshot crash repair must keep working: put and publish
// succeed, the database update fails (rows, snapshot_seq 0, a head), then the
// retry must write a new segment and catch the database up. A guard keyed on
// "snapshot_seq 0 and a head" would refuse exactly this case.
func TestSnapshotFirstSnapshotCrashRepairIsNotRefused(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9105)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 3)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	fail := true
	svc.commitHook = func(*sql.Conn) error {
		if fail {
			fail = false
			return errors.New("simulated crash")
		}
		return nil
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
		t.Fatal("want the simulated crash")
	}
	if _, ok, _ := sink.ReadHead(ctx, batchID); !ok {
		t.Fatal("head should exist after the crash")
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("repair refused: %v", err)
	}
	if seq, _ := snapState(t, db, batchID); seq != 3 {
		t.Fatalf("seq = %d after repair, want 3", seq)
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// An EMPTY batch with a head never gets a root written over it: with nothing
// pending the snapshotter writes nothing (Reserve is what refuses, see (a)).
func TestSnapshotEmptyBatchWithHeadWritesNothing(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9106)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	sink := &countingSink{MemorySink: &MemorySink{}}
	existing := testSwarmAddr(9)
	if err := sink.MemorySink.PublishHead(ctx, batchID, existing); err != nil {
		t.Fatalf("publish head: %v", err)
	}
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if sink.puts != 0 || sink.publishes != 0 {
		t.Fatalf("wrote on an empty batch: puts=%d publishes=%d", sink.puts, sink.publishes)
	}
	if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(existing) {
		t.Fatal("head changed")
	}
}

// (f) A ReadHead failure makes Reserve fail closed: it returns the error and
// writes no rows, rather than assuming there is no head.
func TestReserveGuardReadHeadError(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9106)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)

	readErr := errors.New("sink unavailable")
	sink := &guardSink{MemorySink: &MemorySink{}, readErr: readErr}
	svc := NewService(db, Options{Heads: sink})

	_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))})
	if err == nil || !errors.Is(err, readErr) {
		t.Fatalf("Reserve error = %v, want wrapping %v", err, readErr)
	}
	if errors.Is(err, ErrRestoreRequired) {
		t.Fatal("fail-open: got ErrRestoreRequired instead of the read error")
	}
	if n := countRows(t, db, batchID); n != 0 {
		t.Fatalf("fail-closed Reserve wrote %d rows, want 0", n)
	}
}

// (g) Once the cached state proves the batch non-empty, the guard adds no sink
// read: 50 Reserves on a loaded, non-empty batch never consult the head.
func TestReserveGuardNoSinkReadWhenLoaded(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9107)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 1)

	sink := &guardSink{MemorySink: &MemorySink{}}
	svc := NewService(db, Options{Heads: sink})
	for i := 0; i < 50; i++ {
		a := addr(uint16(i+1), uint16(i+1))
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(a)}); err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
	}
	// The batch has a row, so the guard's count query finds it non-empty and
	// the sink is never consulted.
	if got := atomic.LoadInt32(&sink.reads); got != 0 {
		t.Fatalf("ReadHead calls = %d, want 0 for a non-empty batch", got)
	}
	if n := countRows(t, db, batchID); n != 51 {
		t.Fatalf("rows = %d, want 51", n)
	}
}

// A Snapshotter built over a sink adopts it as the Service's head reader, so
// wiring a snapshotter can never leave Reserve unguarded by omission.
func TestSnapshotterAdoptsHeadReaderForTheGuard(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9108)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	sink := &MemorySink{}
	if err := sink.PublishHead(ctx, batchID, testSwarmAddr(7)); err != nil {
		t.Fatal(err)
	}
	svc := NewService(db, Options{}) // no Heads set
	_ = NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); !errors.Is(err, ErrRestoreRequired) {
		t.Fatalf("Reserve = %v, want ErrRestoreRequired (guard adopted from the snapshotter's sink)", err)
	}
}

// An explicit Heads is never overridden by the snapshotter's sink.
func TestSnapshotterKeepsExplicitHeads(t *testing.T) {
	db := newIssuerTestDB(t)
	explicit := &guardSink{MemorySink: &MemorySink{}}
	svc := NewService(db, Options{Heads: explicit})
	_ = NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{Every: 1, Now: time.Now})
	if svc.headReader() != HeadReader(explicit) {
		t.Fatal("explicit Heads was replaced")
	}
}

// Adoption is atomic: many goroutines constructing snapshotters while Reserve
// runs must be race-free (run under -race), and the first reader wins.
func TestHeadReaderAdoptionIsRaceFree(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9109)
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 1)
	svc := NewService(db, Options{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = NewSnapshotter(svc, &MemorySink{}, SnapshotOptions{Every: 1, Now: time.Now})
		}()
		go func(i int) {
			defer wg.Done()
			_, _ = svc.Reserve(ctx, batchID, []Item{cac(addr(uint16(i+10), uint16(i+10)))})
		}(i)
	}
	wg.Wait()
	if svc.headReader() == nil {
		t.Fatal("no head reader adopted")
	}
}

// RestoreBatch makes its sink the guard's head reader when none is set, so a
// later wipe is checked against the sink the restore actually used.
func TestRestoreAdoptsItsSinkAsHeadReader(t *testing.T) {
	ctx := context.Background()
	batchID := i32(9110)
	const depth = 20
	sink := snapshotInto(t, batchID, depth, buildRestoreItems(rand.New(rand.NewSource(5)), 50, 0))
	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{})
	if svc2.headReader() != nil {
		t.Fatal("precondition: no head reader")
	}
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	if svc2.headReader() == nil {
		t.Fatal("restore did not adopt its sink")
	}
}
