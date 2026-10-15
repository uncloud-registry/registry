package stamper

import (
	"bytes"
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

// randomChain builds a codec-valid, contiguous chain with a random mix of entry
// segments (sizes within maxEntries) and 0..6 restore markers at random
// positions. Addresses are placed in distinct buckets so no bucket can overflow,
// and FirstSeq is assigned contiguously (a marker takes the current seq but
// consumes none). Entry segments never exceed maxEntries, matching production
// where CompactSegmentEntries >= MaxSegmentEntries.
func randomChain(rng *rand.Rand, batchID [32]byte, depth uint8, maxEntries int) []Segment {
	n := 1 + rng.Intn(11)
	type spec struct {
		marker  bool
		size    int
		advance uint16
	}
	specs := make([]spec, n)
	specs[0] = spec{size: 1 + rng.Intn(maxEntries)}
	markers := 0
	for i := 1; i < n; i++ {
		if markers < 6 && rng.Intn(3) == 0 {
			specs[i] = spec{marker: true, advance: uint16(1 + rng.Intn(5))}
			markers++
		} else {
			specs[i] = spec{size: rng.Intn(maxEntries + 1)}
		}
	}
	segs := make([]Segment, 0, n)
	var seq uint64 = 1
	bucket := uint16(0)
	for i, sp := range specs {
		if sp.marker {
			segs = append(segs, Segment{
				Previous: testAddr(byte(i + 1)),
				FirstSeq: seq,
				Restore:  true,
				Advance:  sp.advance,
				BatchID:  batchID,
			})
			continue
		}
		entries := make([][32]byte, sp.size)
		for j := range entries {
			entries[j] = addr(bucket, uint16(i*10+j))
			bucket++
		}
		seg := Segment{FirstSeq: seq, BatchID: batchID, Entries: entries}
		if i == 0 {
			seg.Root = &BatchParams{Depth: depth, BucketDepth: 16, Immutable: true}
		} else {
			seg.Previous = testAddr(byte(i + 1))
		}
		seq += uint64(sp.size)
		segs = append(segs, seg)
	}
	return segs
}

// 1. PlanCompaction property over 200 seeds.
func TestPlanCompactionProperty(t *testing.T) {
	batchID := i32(7701)
	const depth = 40
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		maxEntries := 1 + rng.Intn(8)
		segs := randomChain(rng, batchID, depth, maxEntries)

		plan, err := PlanCompaction(segs, maxEntries)
		if err != nil {
			t.Fatalf("seed %d: PlanCompaction: %v", seed, err)
		}
		if len(plan) > len(segs) {
			t.Fatalf("seed %d: %d output segments > %d input", seed, len(plan), len(segs))
		}

		// Every output encodes once Previous is filled in (zero for the root).
		for i := range plan {
			enc := plan[i]
			if i > 0 {
				enc.Previous = testAddr(byte(0x80 + i))
			}
			if _, err := EncodeSegment(enc); err != nil {
				t.Fatalf("seed %d: output %d does not encode: %v", seed, i, err)
			}
			if !plan[i].Restore && len(plan[i].Entries) > maxEntries {
				t.Fatalf("seed %d: output %d has %d entries > %d", seed, i, len(plan[i].Entries), maxEntries)
			}
		}

		// Equal replay.
		orig, err := ReplayChain(segs, 16, depth)
		if err != nil {
			t.Fatalf("seed %d: replay input: %v", seed, err)
		}
		comp, err := ReplayChain(plan, 16, depth)
		if err != nil {
			t.Fatalf("seed %d: replay plan: %v", seed, err)
		}
		if !sameReplay(orig, comp) {
			t.Fatalf("seed %d: compacted replay differs", seed)
		}

		// Markers preserved in order with their advances.
		var inMarkers, outMarkers []Segment
		for _, s := range segs {
			if s.Restore {
				inMarkers = append(inMarkers, s)
			}
		}
		for _, s := range plan {
			if s.Restore {
				outMarkers = append(outMarkers, s)
			}
		}
		if len(inMarkers) != len(outMarkers) {
			t.Fatalf("seed %d: markers %d -> %d", seed, len(inMarkers), len(outMarkers))
		}
		for i := range inMarkers {
			if inMarkers[i].Advance != outMarkers[i].Advance {
				t.Fatalf("seed %d: marker %d advance %d -> %d", seed, i, inMarkers[i].Advance, outMarkers[i].Advance)
			}
		}

		// FirstSeq contiguous from 1; markers consume none.
		var expected uint64 = 1
		for i, s := range plan {
			if s.FirstSeq != expected {
				t.Fatalf("seed %d: output %d FirstSeq %d, want %d", seed, i, s.FirstSeq, expected)
			}
			if !s.Restore {
				expected += uint64(len(s.Entries))
			}
		}
	}
}

// 2. The naive merge is wrong: the marker's advance must survive.
func TestPlanCompactionKeepsRestoreMarker(t *testing.T) {
	batchID := i32(7702)
	const b = uint16(5)
	root := Segment{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  [][32]byte{addr(b, 1), addr(b, 2)},
	}
	marker := Segment{Previous: testAddr(1), FirstSeq: 3, Restore: true, Advance: 3, BatchID: batchID}
	tail := Segment{Previous: testAddr(2), FirstSeq: 3, BatchID: batchID, Entries: [][32]byte{addr(b, 3)}}

	plan, err := PlanCompaction([]Segment{root, marker, tail}, 64)
	if err != nil {
		t.Fatalf("PlanCompaction: %v", err)
	}
	markers := 0
	for _, s := range plan {
		if s.Restore {
			markers++
			if s.Advance != 3 {
				t.Fatalf("marker advance = %d, want 3", s.Advance)
			}
		}
	}
	if markers != 1 {
		t.Fatalf("plan kept %d markers, want 1", markers)
	}

	res, err := ReplayChain(plan, 16, 20)
	if err != nil {
		t.Fatalf("replay plan: %v", err)
	}
	if len(res.Rows) != 3 {
		t.Fatalf("replayed %d rows, want 3", len(res.Rows))
	}
	if res.Rows[2].Idx != 2+3 {
		t.Fatalf("tail idx = %d, want %d", res.Rows[2].Idx, 2+3)
	}

	// Demonstrating the bug: merging every entry and dropping the marker puts
	// the tail back at idx 2 and would hand out a used slot after a restore.
	naive := []Segment{{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  [][32]byte{addr(b, 1), addr(b, 2), addr(b, 3)},
	}}
	nres, err := ReplayChain(naive, 16, 20)
	if err != nil {
		t.Fatalf("replay naive: %v", err)
	}
	if nres.Rows[2].Idx != 2 {
		t.Fatalf("naive tail idx = %d, want 2 (the bug this test guards)", nres.Rows[2].Idx)
	}
}

// buildCompactableChain builds a DB and a sink whose chain has many small
// segments: entries items are reserved one at a time and snapshotted with
// MaxSegmentEntries segLen, so the chain has one segment per item.
func buildCompactableChain(t *testing.T, batchID [32]byte, depth uint8, items int, segLen, compactCap int) (*sql.DB, *Service, *countingSink, *Snapshotter, uint16) {
	t.Helper()
	ctx := context.Background()
	db := newIssuerTestDB(t)
	insertBatchRow(t, db, batchID, depth, nil)
	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{
		Every: 1, MaxSegmentEntries: segLen, CompactSegmentEntries: compactCap, Now: time.Now,
	})
	bucket := uint16(0)
	for i := 0; i < items; i++ {
		a := addr(bucket, uint16(i))
		bucket++
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(a)}); err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
		if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
			t.Fatalf("snapshot %d: %v", i, err)
		}
	}
	return db, svc, sink, sn, bucket
}

// 3. End to end on a real Service and MemorySink, including a restore marker.
func TestCompactBatchEndToEnd(t *testing.T) {
	ctx := context.Background()
	batchID := i32(7703)
	const depth = 20

	// DB1: ~40 small segments.
	db1, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db1, batchID, depth, nil)
	svc1 := NewService(db1, Options{})
	sink := &MemorySink{}
	sn1 := NewSnapshotter(svc1, sink, SnapshotOptions{
		Every: 1, MaxSegmentEntries: 2, CompactSegmentEntries: 1 << 20, Now: time.Now,
	})
	bucket := uint16(0)
	for round := 0; round < 20; round++ {
		items := make([]Item, 0, 4)
		for k := 0; k < 4; k++ {
			a := addr(bucket, uint16(round*10+k))
			bucket++
			items = append(items, cac(a))
		}
		if _, err := svc1.Reserve(ctx, batchID, items); err != nil {
			t.Fatalf("reserve db1: %v", err)
		}
		if _, err := sn1.SnapshotBatch(ctx, batchID, true); err != nil {
			t.Fatalf("snapshot db1: %v", err)
		}
	}
	if got := len(chainSegments(t, ctx, sink, batchID)); got < 30 {
		t.Fatalf("db1 chain has %d segments, want many", got)
	}

	// DB2 restores (recording a marker), then reserves more and snapshots, so
	// the chain contains a marker in the middle.
	db2, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db2, batchID, depth, nil)
	svc2 := NewService(db2, Options{Heads: sink})
	if _, err := svc2.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore db2: %v", err)
	}
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{
		Every: 1, MaxSegmentEntries: 2, CompactSegmentEntries: 1 << 20, Now: time.Now,
	})
	more := make([]Item, 0, 6)
	for k := 0; k < 6; k++ {
		a := addr(bucket, uint16(k))
		bucket++
		more = append(more, cac(a))
	}
	if _, err := svc2.Reserve(ctx, batchID, more); err != nil {
		t.Fatalf("reserve db2: %v", err)
	}
	if _, err := sn2.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot db2: %v", err)
	}

	segsBefore := chainSegments(t, ctx, sink, batchID)
	if len(segsBefore) < 30 {
		t.Fatalf("chain before compaction has %d segments", len(segsBefore))
	}
	markers := 0
	for _, s := range segsBefore {
		if s.Restore {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("chain has %d markers, want 1", markers)
	}
	seqBefore, _ := snapState(t, db2, batchID)

	res, err := sn2.CompactBatch(ctx, batchID)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if res.Before != len(segsBefore) {
		t.Fatalf("Before = %d, want %d", res.Before, len(segsBefore))
	}
	if res.After >= res.Before {
		t.Fatalf("no shrink: before %d after %d", res.Before, res.After)
	}

	segsAfter := chainSegments(t, ctx, sink, batchID)
	if len(segsAfter) != res.After || len(segsAfter) >= len(segsBefore) {
		t.Fatalf("chain after = %d (result %d), before %d", len(segsAfter), res.After, len(segsBefore))
	}

	seqAfter, refAfter := snapState(t, db2, batchID)
	if seqAfter != seqBefore {
		t.Fatalf("snapshot_seq moved: %d -> %d", seqBefore, seqAfter)
	}
	head, ok, err := sink.ReadHead(ctx, batchID)
	if err != nil || !ok {
		t.Fatalf("read head: ok=%v err=%v", ok, err)
	}
	if !head.Equal(res.Head) {
		t.Fatal("sink head != result head")
	}
	if !head.Equal(swarm.NewAddress(refAfter)) {
		t.Fatal("snapshot_ref != sink head")
	}

	replayed, err := ReplayChain(segsAfter, 16, depth)
	if err != nil {
		t.Fatalf("replay compacted: %v", err)
	}
	wantRows := readRestoreRows(t, db2, batchID)
	if len(replayed.Rows) != len(wantRows) {
		t.Fatalf("replayed %d rows, DB has %d", len(replayed.Rows), len(wantRows))
	}
	for i := range wantRows {
		r := replayed.Rows[i]
		w := wantRows[i]
		if r.Seq != uint64(w.seq) || r.Addr != w.addr || r.Bucket != w.bucket || r.Idx != w.idx {
			t.Fatalf("row %d: replayed %+v, DB %+v", i, r, w)
		}
	}

	// A third fresh DB restores from the compacted head: identical rows and
	// counters at or above the live ones.
	db3, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db3, batchID, depth, nil)
	svc3 := NewService(db3, Options{Heads: sink})
	if _, err := svc3.RestoreBatch(ctx, sink, batchID, RestoreOptions{}); err != nil {
		t.Fatalf("restore db3: %v", err)
	}
	rows3 := readRestoreRows(t, db3, batchID)
	if len(rows3) != len(wantRows) {
		t.Fatalf("db3 has %d rows, want %d", len(rows3), len(wantRows))
	}
	for i := range wantRows {
		if rows3[i].seq != wantRows[i].seq || rows3[i].addr != wantRows[i].addr ||
			rows3[i].bucket != wantRows[i].bucket || rows3[i].idx != wantRows[i].idx {
			t.Fatalf("db3 row %d: %+v, want %+v", i, rows3[i], wantRows[i])
		}
	}
	live := restoreEffectiveCounts(t, db2, batchID)
	restored := restoreEffectiveCounts(t, db3, batchID)
	for b, v := range live {
		if restored[b] < v {
			t.Fatalf("db3 bucket %d count %d < live %d", b, restored[b], v)
		}
	}
}

func TestCompactBatchCrashes(t *testing.T) {
	t.Run("crash before the commit leaves head and database on the old chain", func(t *testing.T) {
		ctx := context.Background()
		batchID := i32(7704)
		db, svc, sink, sn, bucket := buildCompactableChain(t, batchID, 20, 10, 1, 1<<20)
		seq0, ref0 := snapState(t, db, batchID)
		oldTop := swarm.NewAddress(ref0)

		svc.commitHook = func(*sql.Conn) error { return errors.New("simulated crash") }
		if _, err := sn.CompactBatch(ctx, batchID); err == nil {
			t.Fatal("want the simulated crash")
		}
		svc.commitHook = nil
		if seq, ref := snapState(t, db, batchID); seq != seq0 || !swarm.NewAddress(ref).Equal(oldTop) {
			t.Fatalf("DB advanced despite the crash: seq=%d ref=%x", seq, ref)
		}
		if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(oldTop) {
			t.Fatalf("head moved before the commit: %s", head)
		}
		a := addr(bucket, 999)
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(a)}); err != nil {
			t.Fatalf("reserve: %v", err)
		}
		if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
	})

	// Compaction commits snapshot_ref before it publishes. Head reconciliation
	// heals an older remote head only when a committed restore marker
	// authenticates it, so a compaction commit that crashed before the publish
	// must fail closed: the next snapshot refuses rather than republishing the
	// compacted ref over the head (which still names the replay-equivalent old
	// chain).
	for _, pending := range []bool{false, true} {
		name := "crash after the commit, nothing pending fails closed"
		if pending {
			name = "crash after the commit, more reservations fail closed"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			batchID := i32(7705)
			if pending {
				batchID = i32(7706)
			}
			db, svc, sink, sn, bucket := buildCompactableChain(t, batchID, 20, 10, 1, 1<<20)
			_, ref0 := snapState(t, db, batchID)
			oldTop := swarm.NewAddress(ref0)

			svc.afterCommitHook = func(*sql.Conn) error { return errors.New("simulated crash after commit") }
			if _, err := sn.CompactBatch(ctx, batchID); err == nil {
				t.Fatal("want the simulated crash")
			}
			svc.afterCommitHook = nil
			_, ref1 := snapState(t, db, batchID)
			newRef := swarm.NewAddress(ref1)
			if newRef.Equal(oldTop) {
				t.Fatal("the commit did not change snapshot_ref")
			}
			if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(oldTop) {
				t.Fatalf("head moved before the publish: %s", head)
			}
			if pending {
				if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(bucket, 999))}); err != nil {
					t.Fatalf("reserve: %v", err)
				}
			}
			puts, pubs := sink.puts, sink.publishes
			if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
				t.Fatalf("snapshot after a compaction crash = %v, want ErrSnapshotHeadConflict", err)
			}
			if sink.puts != puts || sink.publishes != pubs {
				t.Fatalf("fail-closed snapshot wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
			}
			if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(oldTop) {
				t.Fatalf("head %s was overwritten; want the old chain %s", head, oldTop)
			}
			if _, ref := snapState(t, db, batchID); !swarm.NewAddress(ref).Equal(newRef) {
				t.Fatalf("committed cursor moved on refusal: ref=%x", ref)
			}
		})
	}
}

// 5. A lost compare-and-swap publishes nothing and leaves the winner's head.
func TestCompactBatchCASConflict(t *testing.T) {
	setup := func(t *testing.T, id [32]byte) (*sql.DB, string, *countingSink, *Snapshotter, uint16) {
		ctx := context.Background()
		db, dsn := newIssuerTestDBAt(t)
		insertBatchRow(t, db, id, 20, nil)
		svc := NewService(db, Options{})
		sink := &countingSink{MemorySink: &MemorySink{}}
		sn := NewSnapshotter(svc, sink, SnapshotOptions{
			Every: 1, MaxSegmentEntries: 1, CompactSegmentEntries: 1 << 20, Now: time.Now,
		})
		bucket := uint16(0)
		for i := 0; i < 8; i++ {
			if _, err := svc.Reserve(ctx, id, []Item{cac(addr(bucket, uint16(i)))}); err != nil {
				t.Fatalf("reserve: %v", err)
			}
			bucket++
			if _, err := sn.SnapshotBatch(ctx, id, true); err != nil {
				t.Fatalf("snapshot: %v", err)
			}
		}
		return db, dsn, sink, sn, bucket
	}

	t.Run("a snapshot advanced seq and ref", func(t *testing.T) {
		ctx := context.Background()
		id := i32(7707)
		db, dsn, sink, sn, bucket := setup(t, id)
		db2 := openRawDB(t, dsn)
		b := NewSnapshotter(NewService(db2, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
		armed := true
		sink.BeforePut = func(c context.Context) error {
			if !armed {
				return nil
			}
			armed = false
			a := addr(bucket, 500)
			insertItemRow(t, db, id, 9, i32(9), a, int(toBucket(16, a)), 0)
			_, err := b.SnapshotBatch(c, id, true)
			return err
		}
		pubs := atomic.LoadInt32(&sink.publishes)
		if _, err := sn.CompactBatch(ctx, id); !errors.Is(err, ErrSnapshotConflict) {
			t.Fatalf("got %v, want ErrSnapshotConflict", err)
		}
		_, ref := snapState(t, db, id)
		head, _, _ := sink.ReadHead(ctx, id)
		if !head.Equal(swarm.NewAddress(ref)) {
			t.Fatalf("head %s does not match the database ref %x", head, ref)
		}
		if got := atomic.LoadInt32(&sink.publishes) - pubs; got != 1 {
			t.Fatalf("publishes during the race = %d, want 1 (the winner's only)", got)
		}
	})

	// Only the ref differs: the sequence is equal, so the `snapshot_ref is ?`
	// predicate alone detects the loss.
	t.Run("a second compactor changed only the ref", func(t *testing.T) {
		ctx := context.Background()
		id := i32(7708)
		db, dsn, sink, sn, _ := setup(t, id)
		db2 := openRawDB(t, dsn)
		b := NewSnapshotter(NewService(db2, Options{}), sink, SnapshotOptions{
			Every: 1, MaxSegmentEntries: 1, CompactSegmentEntries: 1 << 20, Now: time.Now,
		})
		seq0, _ := snapState(t, db, id)
		armed := true
		sink.BeforePut = func(c context.Context) error {
			if !armed {
				return nil
			}
			armed = false
			_, err := b.CompactBatch(c, id)
			return err
		}
		if _, err := sn.CompactBatch(ctx, id); !errors.Is(err, ErrSnapshotConflict) {
			t.Fatalf("got %v, want ErrSnapshotConflict", err)
		}
		seq1, ref := snapState(t, db, id)
		if seq1 != seq0 {
			t.Fatalf("seq changed %d -> %d", seq0, seq1)
		}
		head, _, _ := sink.ReadHead(ctx, id)
		if !head.Equal(swarm.NewAddress(ref)) {
			t.Fatalf("head %s does not match the database ref %x", head, ref)
		}
	})
}

// 6. An already-minimal chain is left alone: zero puts and zero publishes.
func TestCompactBatchNothingToCompact(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(7707)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 3)
	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	seq0, ref0 := snapState(t, db, batchID)
	puts0, pubs0 := atomic.LoadInt32(&sink.puts), atomic.LoadInt32(&sink.publishes)

	res, err := sn.CompactBatch(ctx, batchID)
	if err != nil {
		t.Fatalf("compact: %v", err)
	}
	if res.Before != res.After {
		t.Fatalf("before %d != after %d", res.Before, res.After)
	}
	if atomic.LoadInt32(&sink.puts) != puts0 || atomic.LoadInt32(&sink.publishes) != pubs0 {
		t.Fatal("wrote while there was nothing to compact")
	}
	seq1, ref1 := snapState(t, db, batchID)
	if seq1 != seq0 || !bytes.Equal(ref1, ref0) {
		t.Fatal("database changed")
	}
}

// 7. A sink failure on the k-th put publishes nothing and leaves the DB and head
// untouched.
func TestCompactBatchPutFailure(t *testing.T) {
	ctx := context.Background()
	batchID := i32(7708)
	db, _, sink, sn, _ := buildCompactableChain(t, batchID, 20, 9, 1, 3)
	head0, _, _ := sink.ReadHead(ctx, batchID)
	seq0, ref0 := snapState(t, db, batchID)
	pubs0 := atomic.LoadInt32(&sink.publishes)

	var n int32
	sink.MemorySink.BeforePut = func(context.Context) error {
		if atomic.AddInt32(&n, 1) == 2 {
			return errors.New("injected put failure")
		}
		return nil
	}
	if _, err := sn.CompactBatch(ctx, batchID); !errors.Is(err, ErrCompact) {
		t.Fatalf("got %v, want ErrCompact", err)
	}
	if got := atomic.LoadInt32(&sink.publishes); got != pubs0 {
		t.Fatalf("published on a failed compaction: %d -> %d", pubs0, got)
	}
	head1, _, _ := sink.ReadHead(ctx, batchID)
	if !head1.Equal(head0) {
		t.Fatal("head moved on a failed compaction")
	}
	seq1, ref1 := snapState(t, db, batchID)
	if seq1 != seq0 || !bytes.Equal(ref1, ref0) {
		t.Fatal("database changed on a failed compaction")
	}
}

// 8. Reserve completes while CompactBatch is blocked in a slow sink put.
func TestCompactBatchDoesNotBlockReserve(t *testing.T) {
	ctx := context.Background()
	batchID := i32(7709)
	db, svc, sink, sn, bucket := buildCompactableChain(t, batchID, 20, 9, 1, 3)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	sink.MemorySink.BeforePut = func(context.Context) error {
		once.Do(func() { close(entered) })
		<-release
		return nil
	}

	done := make(chan error, 1)
	go func() { _, err := sn.CompactBatch(ctx, batchID); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("compaction never reached the sink")
	}

	reserveDone := make(chan error, 1)
	go func() {
		_, err := svc.Reserve(ctx, batchID, []Item{cac(addr(bucket, 42))})
		reserveDone <- err
	}()
	select {
	case err := <-reserveDone:
		if err != nil {
			t.Fatalf("Reserve while the sink is blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Reserve was blocked by compaction holding a lock")
	}

	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("compact: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not finish after release")
	}
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot after compaction: %v", err)
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// 9. The replay equality check detects a corrupted plan.
func TestSameReplayDetectsMismatch(t *testing.T) {
	a := ReplayResult{
		Rows:    []ReplayRow{{Seq: 1, Addr: testAddr(1), ID: testAddr(1), Bucket: 0, Idx: 0}},
		Counts:  []uint32{1, 0},
		LastSeq: 1,
	}
	if !sameReplay(a, a) {
		t.Fatal("identical replays reported different")
	}
	b := a
	b.Rows = []ReplayRow{{Seq: 1, Addr: testAddr(1), ID: testAddr(1), Bucket: 0, Idx: 1}}
	if sameReplay(a, b) {
		t.Fatal("row mismatch undetected")
	}
	c := a
	c.Counts = []uint32{2, 0}
	if sameReplay(a, c) {
		t.Fatal("count mismatch undetected")
	}
	d := a
	d.LastSeq = 2
	if sameReplay(a, d) {
		t.Fatal("last seq mismatch undetected")
	}
}

func TestCompactBatchRefusesCorruptPlan(t *testing.T) {
	ctx := context.Background()
	batchID := i32(7710)
	db, _, sink, sn, _ := buildCompactableChain(t, batchID, 20, 9, 1, 3)
	seq0, ref0 := snapState(t, db, batchID)
	puts0, pubs0 := atomic.LoadInt32(&sink.puts), atomic.LoadInt32(&sink.publishes)

	sn.planner = func(segs []Segment, maxEntries int) ([]Segment, error) {
		plan, err := PlanCompaction(segs, maxEntries)
		if err != nil {
			return nil, err
		}
		for i := len(plan) - 1; i >= 0; i-- {
			if len(plan[i].Entries) > 0 {
				plan[i].Entries = plan[i].Entries[:len(plan[i].Entries)-1]
				break
			}
		}
		return plan, nil
	}

	if _, err := sn.CompactBatch(ctx, batchID); !errors.Is(err, ErrCompact) {
		t.Fatalf("got %v, want ErrCompact", err)
	}
	if atomic.LoadInt32(&sink.puts) != puts0 || atomic.LoadInt32(&sink.publishes) != pubs0 {
		t.Fatal("wrote a corrupt plan")
	}
	seq1, ref1 := snapState(t, db, batchID)
	if seq1 != seq0 || !bytes.Equal(ref1, ref0) {
		t.Fatal("database changed on a refused plan")
	}
}

// An input segment over the cap would make the plan longer than its input.
func TestPlanCompactionRefusesSegmentOverCap(t *testing.T) {
	root := &BatchParams{Depth: 20, BucketDepth: 16}
	seg := Segment{FirstSeq: 1, Root: root, Entries: [][32]byte{{1}, {2}, {3}}}
	if _, err := PlanCompaction([]Segment{seg}, 1); !errors.Is(err, ErrCompact) {
		t.Fatalf("got %v, want ErrCompact", err)
	}
	if _, err := PlanCompaction([]Segment{seg}, 1<<33); !errors.Is(err, ErrCompact) {
		t.Fatalf("got %v, want ErrCompact for maxEntries over uint32", err)
	}
}

// A chain longer than CompactMaxEntries is refused and nothing is written.
func TestCompactBatchRefusesOverlongChain(t *testing.T) {
	ctx := context.Background()
	batchID := i32(7711)
	db, svc, sink, _, _ := buildCompactableChain(t, batchID, 20, 9, 1, 1<<20)
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, CompactMaxEntries: 4, Now: time.Now})
	seq0, ref0 := snapState(t, db, batchID)
	puts0 := atomic.LoadInt32(&sink.puts)
	if _, err := sn.CompactBatch(ctx, batchID); err == nil {
		t.Fatal("want a refusal for a chain over CompactMaxEntries")
	}
	seq1, ref1 := snapState(t, db, batchID)
	if seq1 != seq0 || !bytes.Equal(ref1, ref0) || atomic.LoadInt32(&sink.puts) != puts0 {
		t.Fatal("state changed on a refused compaction")
	}
}
