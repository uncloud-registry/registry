package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// countingSink wraps a MemorySink and counts the calls the snapshotter makes, so
// a test can assert that a gap or conflict wrote nothing.
type countingSink struct {
	*MemorySink
	puts      int32
	publishes int32
}

func (c *countingSink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	atomic.AddInt32(&c.puts, 1)
	return c.MemorySink.PutSegment(ctx, batchID, data)
}

func (c *countingSink) PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error {
	atomic.AddInt32(&c.publishes, 1)
	return c.MemorySink.PublishHead(ctx, batchID, ref)
}

func snapState(t *testing.T, db *sql.DB, batchID [32]byte) (int64, []byte) {
	t.Helper()
	var seq int64
	var ref []byte
	if err := db.QueryRow(`select snapshot_seq, snapshot_ref from stamp_batches where batch_id = ?`, batchID[:]).
		Scan(&seq, &ref); err != nil {
		t.Fatalf("read snapshot state: %v", err)
	}
	return seq, ref
}

func dbAddrs(t *testing.T, db *sql.DB, batchID [32]byte) [][32]byte {
	t.Helper()
	rows, err := db.Query(`select addr from stamp_items where batch_id = ? order by seq`, batchID[:])
	if err != nil {
		t.Fatalf("query db addrs: %v", err)
	}
	defer rows.Close()
	var out [][32]byte
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var a [32]byte
		copy(a[:], raw)
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func chainSegments(t *testing.T, ctx context.Context, sink SegmentSink, batchID [32]byte) []Segment {
	t.Helper()
	head, ok, err := sink.ReadHead(ctx, batchID)
	if err != nil {
		t.Fatalf("read head: %v", err)
	}
	if !ok {
		t.Fatalf("no head for batch %x", batchID[:4])
	}
	segs, err := WalkChain(ctx, sink, batchID, head, 0, 0)
	if err != nil {
		t.Fatalf("walk chain: %v", err)
	}
	return segs
}

func chainEntries(t *testing.T, ctx context.Context, sink SegmentSink, batchID [32]byte) [][32]byte {
	t.Helper()
	var out [][32]byte
	for _, s := range chainSegments(t, ctx, sink, batchID) {
		out = append(out, s.Entries...)
	}
	return out
}

func assertAddrsEqual(t *testing.T, got, want [][32]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("entries = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("entry %d = %x, want %x", i, got[i], want[i])
		}
	}
}

func assertNoHead(t *testing.T, sink SegmentSink, batchID [32]byte) {
	t.Helper()
	if _, ok, err := sink.ReadHead(context.Background(), batchID); err != nil {
		t.Fatalf("read head: %v", err)
	} else if ok {
		t.Fatal("expected no head")
	}
}

func seedItems(t *testing.T, db *sql.DB, batchID [32]byte, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		insertItemRow(t, db, batchID, i, i32(10000+i), addr(uint16(i), uint16(i)), i-1, 0)
	}
}

// T1 due logic with an injected clock.
func TestSnapshotterDueLogic(t *testing.T) {
	ctx := context.Background()
	const every = 4
	const interval = 10 * time.Minute
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	newBatch := func(t *testing.T, id int) (*sql.DB, [32]byte) {
		db := newIssuerTestDB(t)
		batchID := i32(id)
		insertBatchRow(t, db, batchID, 20, nil)
		return db, batchID
	}

	t.Run("below every before interval writes nothing", func(t *testing.T) {
		db, batchID := newBatch(t, 101)
		seedItems(t, db, batchID, every-1)
		sink := &countingSink{MemorySink: &MemorySink{}}
		clk := base
		sn := NewSnapshotter(NewService(db, Options{}), sink,
			SnapshotOptions{Every: every, Interval: interval, Now: func() time.Time { return clk }})
		res, err := sn.SnapshotBatch(ctx, batchID, false)
		if err != nil {
			t.Fatal(err)
		}
		if res.Segments != 0 || res.Entries != 0 || res.SnapshotSeq != 0 || !res.Head.IsZero() {
			t.Fatalf("expected zero result, got %+v", res)
		}
		if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
			t.Fatalf("state moved: seq=%d ref=%x", seq, ref)
		}
		if sink.puts != 0 || sink.publishes != 0 {
			t.Fatalf("sink calls: puts=%d publishes=%d", sink.puts, sink.publishes)
		}
	})

	t.Run("exactly every writes", func(t *testing.T) {
		db, batchID := newBatch(t, 102)
		seedItems(t, db, batchID, every)
		sink := &countingSink{MemorySink: &MemorySink{}}
		clk := base
		sn := NewSnapshotter(NewService(db, Options{}), sink,
			SnapshotOptions{Every: every, Interval: interval, Now: func() time.Time { return clk }})
		res, err := sn.SnapshotBatch(ctx, batchID, false)
		if err != nil {
			t.Fatal(err)
		}
		if res.Segments != 1 || res.Entries != every || res.SnapshotSeq != every {
			t.Fatalf("result = %+v, want 1 segment %d entries", res, every)
		}
		if seq, ref := snapState(t, db, batchID); seq != every || len(ref) != 32 {
			t.Fatalf("state = seq %d ref %x", seq, ref)
		}
	})

	t.Run("interval elapsed with one pending writes", func(t *testing.T) {
		db, batchID := newBatch(t, 103)
		seedItems(t, db, batchID, 1)
		sink := &countingSink{MemorySink: &MemorySink{}}
		clk := base
		sn := NewSnapshotter(NewService(db, Options{}), sink,
			SnapshotOptions{Every: every, Interval: interval, Now: func() time.Time { return clk }})
		if _, err := sn.SnapshotBatch(ctx, batchID, false); err != nil {
			t.Fatal(err)
		}
		if sink.puts != 0 {
			t.Fatal("wrote before the interval elapsed")
		}
		clk = base.Add(interval)
		res, err := sn.SnapshotBatch(ctx, batchID, false)
		if err != nil {
			t.Fatal(err)
		}
		if res.Segments != 1 || res.Entries != 1 {
			t.Fatalf("result = %+v, want 1 segment 1 entry", res)
		}
	})

	t.Run("interval elapsed with zero pending writes nothing", func(t *testing.T) {
		db, batchID := newBatch(t, 104)
		sink := &countingSink{MemorySink: &MemorySink{}}
		clk := base
		sn := NewSnapshotter(NewService(db, Options{}), sink,
			SnapshotOptions{Every: every, Interval: interval, Now: func() time.Time { return clk }})
		if _, err := sn.SnapshotBatch(ctx, batchID, false); err != nil {
			t.Fatal(err)
		}
		clk = base.Add(interval)
		res, err := sn.SnapshotBatch(ctx, batchID, false)
		if err != nil {
			t.Fatal(err)
		}
		if res.Segments != 0 || res.Entries != 0 {
			t.Fatalf("wrote with no pending entries: %+v", res)
		}
		if sink.puts != 0 || sink.publishes != 0 {
			t.Fatalf("sink calls: puts=%d publishes=%d", sink.puts, sink.publishes)
		}
	})

	t.Run("force with one pending writes", func(t *testing.T) {
		db, batchID := newBatch(t, 105)
		seedItems(t, db, batchID, 1)
		sink := &countingSink{MemorySink: &MemorySink{}}
		clk := base
		sn := NewSnapshotter(NewService(db, Options{}), sink,
			SnapshotOptions{Every: every, Interval: interval, Now: func() time.Time { return clk }})
		res, err := sn.SnapshotBatch(ctx, batchID, true)
		if err != nil {
			t.Fatal(err)
		}
		if res.Segments != 1 || res.Entries != 1 {
			t.Fatalf("result = %+v, want force to write", res)
		}
	})
}

// T2 happy path with two batches interleaved.
func TestSnapshotterHappyPathTwoBatches(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchA, batchB := i32(201), i32(202)
	insertBatchRow(t, db, batchA, 20, nil)
	insertBatchRow(t, db, batchB, 17, nil)

	// Interleave insertions.
	insertItemRow(t, db, batchA, 1, i32(1), addr(0, 1), 0, 0)
	insertItemRow(t, db, batchB, 1, i32(1), addr(1, 1), 1, 0)
	insertItemRow(t, db, batchA, 2, i32(2), addr(0, 2), 0, 1)
	insertItemRow(t, db, batchB, 2, i32(2), addr(1, 2), 1, 1)
	insertItemRow(t, db, batchA, 3, i32(3), addr(0, 3), 0, 2)
	insertItemRow(t, db, batchB, 3, i32(3), addr(1, 3), 1, 2)

	svc := NewService(db, Options{})
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 2, Now: time.Now})

	for _, batchID := range [][32]byte{batchA, batchB} {
		if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
			t.Fatalf("snapshot %x: %v", batchID[:4], err)
		}
	}

	for _, tc := range []struct {
		batchID    [32]byte
		depth      uint8
		expEntries int
	}{{batchA, 20, 3}, {batchB, 17, 3}} {
		segs := chainSegments(t, ctx, sink, tc.batchID)
		if len(segs) != 2 {
			t.Fatalf("batch %x: %d segments, want 2", tc.batchID[:4], len(segs))
		}
		if segs[0].Root == nil || segs[0].Root.Depth != tc.depth || segs[0].Root.BucketDepth != 16 || !segs[0].Root.Immutable {
			t.Fatalf("batch %x: root = %+v", tc.batchID[:4], segs[0].Root)
		}
		if segs[0].Previous != ([32]byte{}) {
			t.Fatalf("batch %x: root has previous", tc.batchID[:4])
		}
		if len(segs[0].Entries) != 2 || len(segs[1].Entries) != 1 {
			t.Fatalf("batch %x: segment sizes %d,%d", tc.batchID[:4], len(segs[0].Entries), len(segs[1].Entries))
		}
		if segs[1].Root != nil {
			t.Fatalf("batch %x: non-first segment is a root", tc.batchID[:4])
		}
		// The second segment's Previous is the first segment's reference.
		ref0 := swarm.NewAddress(sha256Sum(mustEncode(t, segs[0])))
		if segs[1].Previous != prevOf(ref0) {
			t.Fatalf("batch %x: previous ref mismatch", tc.batchID[:4])
		}
		assertAddrsEqual(t, chainEntries(t, ctx, sink, tc.batchID), dbAddrs(t, db, tc.batchID))
		if got := chainEntries(t, ctx, sink, tc.batchID); len(got) != tc.expEntries {
			t.Fatalf("batch %x: %d entries", tc.batchID[:4], len(got))
		}
		seq, ref := snapState(t, db, tc.batchID)
		last := swarm.NewAddress(sha256Sum(mustEncode(t, segs[len(segs)-1])))
		if seq != 3 || prevOf(last) != prevOf(swarm.NewAddress(ref)) {
			t.Fatalf("batch %x: DB state seq=%d ref=%x want last end/ref", tc.batchID[:4], seq, ref)
		}
	}

	// No cross-contamination.
	ae := chainEntries(t, ctx, sink, batchA)
	be := chainEntries(t, ctx, sink, batchB)
	if len(ae) != 3 || len(be) != 3 {
		t.Fatalf("entry counts %d %d", len(ae), len(be))
	}
}

// T3 backlog split across segments; a put failure leaves earlier segments durable.
func TestSnapshotterBacklogAndPartialPutFailure(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(301)
	insertBatchRow(t, db, batchID, 20, nil)
	const maxSeg = 5
	const total = 3*maxSeg + 5 // 20 -> 4 segments of 5
	seedItems(t, db, batchID, total)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: maxSeg, Now: time.Now})

	var n int32
	sink.MemorySink.BeforePut = func(context.Context) error {
		if atomic.AddInt32(&n, 1) == 3 {
			return errors.New("injected put failure on 3rd segment")
		}
		return nil
	}

	res, err := sn.SnapshotBatch(ctx, batchID, true)
	if err == nil {
		t.Fatal("expected the injected put failure")
	}
	if res.Segments != 2 || res.Entries != uint64(2*maxSeg) {
		t.Fatalf("partial result = %+v, want 2 segments", res)
	}
	if seq, ref := snapState(t, db, batchID); seq != 2*maxSeg || len(ref) != 32 {
		t.Fatalf("DB after partial = seq %d ref %x, want %d", seq, ref, 2*maxSeg)
	}
	head, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok || !head.Equal(res.Head) {
		t.Fatalf("head after partial = %v/%v, want result head", head, ok)
	}

	// Finish the rest with no loss or duplicate.
	sink.MemorySink.BeforePut = nil
	res2, err := sn.SnapshotBatch(ctx, batchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Segments != 2 {
		t.Fatalf("finish wrote %d segments, want 2", res2.Segments)
	}
	segs := chainSegments(t, ctx, sink, batchID)
	if len(segs) != 4 {
		t.Fatalf("%d segments, want 4", len(segs))
	}
	for i, seg := range segs {
		if len(seg.Entries) > maxSeg {
			t.Fatalf("segment %d has %d entries > %d", i, len(seg.Entries), maxSeg)
		}
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
	if seq, _ := snapState(t, db, batchID); seq != total {
		t.Fatalf("final seq = %d, want %d", seq, total)
	}
}

// T4 put/publish failures leave the DB and head untouched; the retry is byte-identical.
func TestSnapshotterPutAndPublishFailures(t *testing.T) {
	ctx := context.Background()

	t.Run("put failure then byte-identical retry", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchID := i32(401)
		insertBatchRow(t, db, batchID, 20, nil)
		seedItems(t, db, batchID, 2)
		svc := NewService(db, Options{})
		sink := &countingSink{MemorySink: &MemorySink{}}
		var fail int32 = 1
		sink.MemorySink.BeforePut = func(context.Context) error {
			if atomic.AddInt32(&fail, -1) >= 0 {
				return errors.New("injected put failure")
			}
			return nil
		}
		sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

		if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
			t.Fatal("expected put failure")
		}
		if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
			t.Fatalf("DB moved on put failure: seq=%d ref=%x", seq, ref)
		}
		assertNoHead(t, sink, batchID)

		res, err := sn.SnapshotBatch(ctx, batchID, true)
		if err != nil {
			t.Fatalf("retry: %v", err)
		}
		want := Segment{
			BatchID:  batchID,
			FirstSeq: 1,
			Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
			Entries:  dbAddrs(t, db, batchID),
		}
		wantRef := swarm.NewAddress(sha256Sum(mustEncode(t, want)))
		if !res.Head.Equal(wantRef) {
			t.Fatalf("retry head = %s, want byte-identical %s", res.Head, wantRef)
		}
	})

	t.Run("publish failure then retry", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchID := i32(402)
		insertBatchRow(t, db, batchID, 20, nil)
		seedItems(t, db, batchID, 2)
		svc := NewService(db, Options{})
		sink := &countingSink{MemorySink: &MemorySink{}}
		var fail int32 = 1
		sink.MemorySink.BeforePublish = func(context.Context) error {
			if atomic.AddInt32(&fail, -1) >= 0 {
				return errors.New("injected publish failure")
			}
			return nil
		}
		sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

		if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
			t.Fatal("expected publish failure")
		}
		if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
			t.Fatalf("DB moved on publish failure: seq=%d ref=%x", seq, ref)
		}
		assertNoHead(t, sink, batchID)

		if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
			t.Fatalf("retry: %v", err)
		}
		if _, ok, _ := sink.ReadHead(ctx, batchID); !ok {
			t.Fatal("retry did not publish a head")
		}
	})
}

// T5 crash between publish and the database update: the next run repairs the
// chain, the orphaned segment is unreachable, and no entry is lost or doubled.
func TestSnapshotterCrashBetweenPublishAndDBUpdate(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(501)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("first snapshot: %v", err)
	}
	// Add three more entries, then simulate a crash: publish succeeds but the
	// database advance does not commit.
	insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)
	insertItemRow(t, db, batchID, 4, i32(4), addr(0, 4), 0, 3)
	insertItemRow(t, db, batchID, 5, i32(5), addr(0, 5), 0, 4)

	var once sync.Once
	svc.commitHook = func(*sql.Conn) error {
		var err error
		once.Do(func() { err = errors.New("simulated crash before commit") })
		return err
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
		t.Fatal("expected the simulated commit failure")
	}
	svc.commitHook = nil

	// The database still holds the old snapshot_seq/ref, so the head is ahead.
	seq, ref := snapState(t, db, batchID)
	if seq != 2 || len(ref) != 32 {
		t.Fatalf("DB advanced despite the crash: seq=%d ref=%x", seq, ref)
	}
	orphan, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok {
		t.Fatal("no head after the orphaned publish")
	}
	if orphan.Equal(swarm.NewAddress(ref)) {
		t.Fatal("head is not ahead of the database")
	}
	// The head already links to the old database ref, so the chain from it is
	// complete even before the repair advances the database.
	if segs := chainSegments(t, ctx, sink, batchID); len(segs) != 2 || segs[1].Previous != prevOf(swarm.NewAddress(ref)) {
		t.Fatalf("pre-repair chain not linked to the old ref: %d segments", len(segs))
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))

	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("repair snapshot: %v", err)
	}
	// The sink is content-addressed, so the repaired segment is byte-identical
	// to the already-published one and the head adopts that same reference; the
	// database catches up to it.
	repaired, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok || !repaired.Equal(orphan) {
		t.Fatalf("repair did not adopt the published head: %v/%v", repaired, ok)
	}
	seq, ref = snapState(t, db, batchID)
	if seq != 5 || !swarm.NewAddress(ref).Equal(repaired) {
		t.Fatalf("database did not catch up: seq=%d ref=%x", seq, ref)
	}
	segs := chainSegments(t, ctx, sink, batchID)
	if len(segs) != 2 {
		t.Fatalf("chain has %d segments, want 2", len(segs))
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// T6 CAS conflict: a concurrent writer advances snapshot_seq and we must not
// overwrite it.
func TestSnapshotterCASConflict(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(601)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 3)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	// Another writer advances the cursor while we are between the publish and
	// the compare-and-swap; only the snapshot_seq condition can detect it.
	sink.BeforePublish = func(context.Context) error {
		_, err := db.Exec(`update stamp_batches set snapshot_seq = snapshot_seq + 100 where batch_id = ?`, batchID[:])
		return err
	}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

	_, err := sn.SnapshotBatch(ctx, batchID, true)
	if !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("got %v, want ErrSnapshotConflict", err)
	}
	seq, _ := snapState(t, db, batchID)
	if seq != 100 {
		t.Fatalf("other writer's value overwritten: seq=%d", seq)
	}
}

// T7 gap guard, unknown batch and the snapshot_ref/seq invariant.
func TestSnapshotterGapUnknownAndStateErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("gap", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchID := i32(701)
		insertBatchRow(t, db, batchID, 20, nil)
		insertItemRow(t, db, batchID, 1, i32(1), addr(0, 1), 0, 0)
		insertItemRow(t, db, batchID, 2, i32(2), addr(0, 2), 0, 1)
		insertItemRow(t, db, batchID, 4, i32(4), addr(0, 4), 0, 3) // seq 3 missing
		sink := &countingSink{MemorySink: &MemorySink{}}
		sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})

		_, err := sn.SnapshotBatch(ctx, batchID, true)
		if !errors.Is(err, ErrSnapshotGap) {
			t.Fatalf("got %v, want ErrSnapshotGap", err)
		}
		if sink.puts != 0 || sink.publishes != 0 {
			t.Fatalf("gap wrote: puts=%d publishes=%d", sink.puts, sink.publishes)
		}
		if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
			t.Fatalf("gap moved state: seq=%d ref=%x", seq, ref)
		}
		assertNoHead(t, sink, batchID)
		if hex := fmt.Sprintf("%x", addr(0, 4)); errors.Is(err, ErrSnapshotGap) && containsBytes(err.Error(), hex) {
			t.Fatalf("error leaked entry bytes: %v", err)
		}
	})

	t.Run("unknown batch", func(t *testing.T) {
		db := newIssuerTestDB(t)
		sink := &MemorySink{}
		sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
		_, err := sn.SnapshotBatch(ctx, i32(7999), true)
		if !errors.Is(err, ErrBatchUnknown) {
			t.Fatalf("got %v, want ErrBatchUnknown", err)
		}
	})

	t.Run("ref set with seq zero is state error", func(t *testing.T) {
		db := newIssuerTestDB(t)
		batchID := i32(703)
		insertBatchRow(t, db, batchID, 20, nil)
		// snapshot_seq > 0 with a NULL ref: the schema allows this raw write and
		// it violates the snapshotter's invariant.
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 5 where batch_id = ?`, batchID[:]); err != nil {
			t.Fatalf("raw setup: %v", err)
		}
		sink := &countingSink{MemorySink: &MemorySink{}}
		sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
		_, err := sn.SnapshotBatch(ctx, batchID, true)
		if !errors.Is(err, ErrSnapshotState) {
			t.Fatalf("got %v, want ErrSnapshotState", err)
		}
		if sink.puts != 0 || sink.publishes != 0 {
			t.Fatalf("state error wrote: puts=%d publishes=%d", sink.puts, sink.publishes)
		}
	})
}

func containsBytes(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// T8 the sink call never holds the Service batch lock or write gate: Reserve
// completes while PutSegment blocks, and the entries reserved meanwhile land in
// the next snapshot.
func TestSnapshotterNeverBlocksReserve(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(801)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink.BeforePut = func(context.Context) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 8192, Now: time.Now})

	type snapRes struct {
		res SnapshotResult
		err error
	}
	snapDone := make(chan snapRes, 1)
	go func() {
		res, err := sn.SnapshotBatch(ctx, batchID, true)
		snapDone <- snapRes{res, err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot never reached the sink")
	}

	reserveDone := make(chan error, 1)
	go func() {
		_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(5, 1))})
		reserveDone <- err
	}()
	select {
	case err := <-reserveDone:
		if err != nil {
			t.Fatalf("Reserve while sink blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Reserve was blocked by the snapshotter holding a lock")
	}

	close(release)
	select {
	case r := <-snapDone:
		if r.err != nil {
			t.Fatalf("snapshot: %v", r.err)
		}
		if r.res.Entries != 2 {
			t.Fatalf("first snapshot entries = %d, want 2 (the new one arrived later)", r.res.Entries)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not finish after release")
	}

	// The entry reserved during the block is not in the first snapshot.
	first := chainEntries(t, ctx, sink, batchID)
	if len(first) != 2 {
		t.Fatalf("first chain has %d entries, want 2", len(first))
	}
	// The next snapshot picks it up with no skip and no phantom.
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatal(err)
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// T9 concurrency under -race: reservations and snapshotting interleave; the
// chain stays linear and complete.
func TestSnapshotterConcurrentReserveAndSnapshot(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(901)
	insertBatchRow(t, db, batchID, 20, nil)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 7, Now: time.Now})

	const total = 400
	var reserved int32
	reserveDone := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(reserveDone)
		for i := 1; i <= total; i++ {
			// Distinct bucket per item keeps indexes valid at depth 20 (16 slots).
			a := addr(uint16(i%60000), uint16(i))
			if _, err := svc.Reserve(ctx, batchID, []Item{cac(a)}); err != nil {
				t.Errorf("reserve %d: %v", i, err)
				return
			}
			atomic.AddInt32(&reserved, 1)
			if i%17 == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for atomic.LoadInt32(&reserved) < total {
			select {
			case <-reserveDone:
				return
			default:
			}
			if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
				t.Errorf("snapshot loop: %v", err)
				return
			}
		}
	}()
	wg.Wait()

	// Many concurrent snapshot calls must not fork the chain.
	var swg sync.WaitGroup
	for g := 0; g < 4; g++ {
		swg.Add(1)
		go func() {
			defer swg.Done()
			for k := 0; k < 20; k++ {
				if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
					t.Errorf("concurrent snapshot: %v", err)
					return
				}
			}
		}()
	}
	swg.Wait()

	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("final snapshot: %v", err)
	}
	want := dbAddrs(t, db, batchID)
	got := chainEntries(t, ctx, sink, batchID)
	if len(want) != total {
		t.Fatalf("DB has %d addrs, want %d", len(want), total)
	}
	assertAddrsEqual(t, got, want)
	seq, _ := snapState(t, db, batchID)
	if seq != total {
		t.Fatalf("snapshot_seq = %d, want %d", seq, total)
	}
}

// Review fixes: two Snapshotters on one Service share one per-batch lock, the
// head is repaired after a lost compare-and-swap, the update takes the write
// gate, and a zero-length ref is not mistaken for NULL.

func TestSnapshottersOnOneServiceDoNotFork(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(1001)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 40)
	svc := NewService(db, Options{})
	sink := &MemorySink{}
	a := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 3, Now: time.Now})
	b := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 3, Now: time.Now})
	var wg sync.WaitGroup
	for _, sn := range []*Snapshotter{a, b, a, b} {
		wg.Add(1)
		go func(sn *Snapshotter) {
			defer wg.Done()
			if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
				t.Errorf("snapshot: %v", err)
			}
		}(sn)
	}
	wg.Wait()
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// signalSink wraps a countingSink and runs afterPublish after each successful
// PublishHead returns, so a test can observe that a publish completed.
type signalSink struct {
	*countingSink
	afterPublish func()
}

func (s *signalSink) PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error {
	err := s.countingSink.PublishHead(ctx, batchID, ref)
	if s.afterPublish != nil {
		s.afterPublish()
	}
	return err
}

// TestSnapshotterLostCASFailsClosed replaces the old unsafe-repair test: a lost
// cursor compare-and-swap no longer republishes the database ref, so the winner's
// database ref is left alone and the head is whatever this call last published.
func TestSnapshotterLostCASFailsClosed(t *testing.T) {
	ctx := context.Background()
	db, dsn := newIssuerTestDBAt(t)
	batchID := i32(1002)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	sink := &MemorySink{}
	a := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	// A second process: its own Service (and so its own lock) on the same file.
	db2 := openRawDB(t, dsn)
	b := NewSnapshotter(NewService(db2, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	armed := true
	sink.BeforePublish = func(ctx context.Context) error {
		if !armed {
			return nil
		}
		armed = false
		// The other writer sees more rows, snapshots and wins the CAS first.
		insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)
		_, err := b.SnapshotBatch(ctx, batchID, true)
		return err
	}
	if _, err := a.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotConflict) {
		t.Fatalf("A: %v, want ErrSnapshotConflict", err)
	}
	seq, ref := snapState(t, db, batchID)
	if seq != 3 || len(ref) != 32 {
		t.Fatalf("winner's cursor = seq %d ref %x, want seq 3", seq, ref)
	}
	// Fail closed: no blind repair, so the head stays A's own last publish and is
	// not rewritten to the winner's database ref.
	head, _, _ := sink.ReadHead(ctx, batchID)
	want := swarm.NewAddress(sha256Sum(mustEncode(t, Segment{
		BatchID:  batchID,
		FirstSeq: 1,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  dbAddrs(t, db, batchID)[:2],
	})))
	if !head.Equal(want) {
		t.Fatalf("head = %s, want A's own last publish %s (no repair)", head, want)
	}
	if head.Equal(swarm.NewAddress(ref)) {
		t.Fatal("head was repaired to the winner's database ref")
	}
}

// TestSnapshotterLostCASLeavesNewerHeadUntouched is the race-seam test: the
// remote head changes again after the cursor CAS is lost. The snapshotter must
// fail closed, publish nothing, and leave the newer head in place.
func TestSnapshotterLostCASLeavesNewerHeadUntouched(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(1007)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	raw := &MemorySink{}
	count := &countingSink{MemorySink: raw}
	published := make(chan struct{})
	var once sync.Once
	sink := &signalSink{countingSink: count, afterPublish: func() { once.Do(func() { close(published) }) }}

	// Hold the write gate so the snapshot blocks between its publish and its
	// compare-and-swap, giving the test a seam to change the remote head.
	var gate sync.Mutex
	gate.Lock()
	svc := NewService(db, Options{WriteGate: &gate})
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

	type result struct {
		res SnapshotResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		res, err := sn.SnapshotBatch(ctx, batchID, true)
		done <- result{res, err}
	}()

	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot never published its segment")
	}

	// Another writer advances the cursor and publishes a newer head while the
	// snapshot is still blocked on the gate.
	newer := testSwarmAddr(0xF1)
	if _, err := db.Exec(`update stamp_batches set snapshot_seq = 2, snapshot_ref = ? where batch_id = ?`,
		newer.Bytes(), batchID[:]); err != nil {
		t.Fatalf("advance cursor: %v", err)
	}
	if err := raw.PublishHead(ctx, batchID, newer); err != nil {
		t.Fatalf("publish newer head: %v", err)
	}
	pubs, puts := atomic.LoadInt32(&count.publishes), atomic.LoadInt32(&count.puts)
	gate.Unlock()

	got := <-done
	if !errors.Is(got.err, ErrSnapshotConflict) {
		t.Fatalf("err = %v, want ErrSnapshotConflict", got.err)
	}
	if atomic.LoadInt32(&count.publishes) != pubs || atomic.LoadInt32(&count.puts) != puts {
		t.Fatalf("lost CAS wrote: puts %d->%d publishes %d->%d",
			puts, atomic.LoadInt32(&count.puts), pubs, atomic.LoadInt32(&count.publishes))
	}
	head, _, _ := raw.ReadHead(ctx, batchID)
	if !head.Equal(newer) {
		t.Fatalf("newer head was overwritten: %s", head)
	}
}

func TestSnapshotterUpdateTakesWriteGate(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(1003)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	var gate sync.Mutex
	svc := NewService(db, Options{WriteGate: &gate})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

	gate.Lock()
	done := make(chan error, 1)
	go func() { _, err := sn.SnapshotBatch(ctx, batchID, true); done <- err }()
	deadline := time.Now().Add(3 * time.Second)
	for atomic.LoadInt32(&sink.publishes) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("snapshotter did not reach the publish while the gate was held")
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	if seq, _ := snapState(t, db, batchID); seq != 0 {
		t.Fatalf("database advanced to %d while the write gate was held", seq)
	}
	gate.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("snapshot did not finish after the gate was released")
	}
	if seq, _ := snapState(t, db, batchID); seq != 2 {
		t.Fatalf("seq = %d, want 2", seq)
	}
}

func TestSnapshotterZeroLengthRefIsNotNull(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(1004)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	if _, err := db.Exec(`update stamp_batches set snapshot_ref = x'' where batch_id = ?`, batchID[:]); err != nil {
		t.Fatalf("raw setup: %v", err)
	}
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotState) {
		t.Fatalf("got %v, want ErrSnapshotState", err)
	}
	if sink.puts != 0 || sink.publishes != 0 {
		t.Fatalf("state error wrote: puts=%d publishes=%d", sink.puts, sink.publishes)
	}
}

// A second caller for a slow batch must not block callers of other batches.
func TestSnapshotterSlowBatchDoesNotBlockOthers(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	slow, other := i32(1005), i32(1006)
	for _, b := range [][32]byte{slow, other} {
		insertBatchRow(t, db, b, 20, nil)
		seedItems(t, db, b, 2)
	}
	sink := &MemorySink{}
	release := make(chan struct{})
	entered := make(chan struct{}, 4)
	sink.BeforePut = func(ctx context.Context) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	go func() { _, _ = sn.SnapshotBatch(ctx, slow, true) }()
	<-entered
	go func() { _, _ = sn.SnapshotBatch(ctx, slow, true) }() // second caller queues on the slow batch
	time.Sleep(100 * time.Millisecond)
	sink2 := make(chan error, 1)
	go func() { _, err := sn.SnapshotBatch(ctx, other, true); sink2 <- err }()
	select {
	case <-entered:
		// the other batch reached its sink call while the slow batch is held
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("a queued caller for one batch blocked another batch")
	}
	close(release)
	<-sink2
}
