package stamper

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// These tests exercise the real remote-head reconciliation seam against SQLite
// and a fake content-addressed sink: a publish-before-CAS crash must be
// recovered from the authenticated head, and an unrelated/malformed head must
// fail closed before any PutSegment or PublishHead.

// publishBeforeCAS crashes a SnapshotBatch after PutSegment+PublishHead but
// before the database compare-and-swap commits, using the write-transaction
// commit hook. It returns after the failed call; the head is ahead of the DB.
func crashBeforeCAS(t *testing.T, svc *Service) {
	t.Helper()
	var once bool
	svc.commitHook = func(*sql.Conn) error {
		if !once {
			once = true
			return errors.New("simulated publish-before-CAS crash")
		}
		return nil
	}
}

// TestReconcileFirstSegmentPublishBeforeCAS proves the normal first-snapshot
// crash state (head published, snapshot cursor still unborn) is recovered by
// CAS-advancing the cursor to the already-published deterministic segment,
// without republishing and without overwriting anything.
func TestReconcileFirstSegmentPublishBeforeCAS(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6101)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 3)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})

	crashBeforeCAS(t, svc)
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
		t.Fatal("expected the simulated crash")
	}
	svc.commitHook = nil
	// The cursor is still unborn, but the head was published.
	if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
		t.Fatalf("DB advanced despite the crash: seq=%d", seq)
	}
	head, ok, _ := sink.ReadHead(ctx, batchID)
	if !ok {
		t.Fatal("no head after the crashed publish")
	}
	puts, pubs := sink.puts, sink.publishes

	// Restart: a fresh Service/Snapshotter over the same database and sink.
	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	res, err := sn2.SnapshotBatch(ctx, batchID, true)
	if err != nil {
		t.Fatalf("recover first segment: %v", err)
	}
	if res.Segments != 0 {
		t.Fatalf("recovery republished %d segments, want 0 (CAS-advance only)", res.Segments)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("recovery wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	seq, ref := snapState(t, db, batchID)
	if seq != 3 || !swarm.NewAddress(ref).Equal(head) {
		t.Fatalf("cursor not advanced to the published child: seq=%d ref=%x head=%s", seq, ref, head)
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
}

// TestReconcileLaterSegmentPublishBeforeCAS proves a crash on a later segment
// (an existing cursor plus one published child) is recovered by advancing the
// cursor to the child and continuing any remaining pending tail in new
// segments.
func TestReconcileLaterSegmentPublishBeforeCAS(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6102)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 2, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	_, refBefore := snapState(t, db, batchID)

	insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)
	insertItemRow(t, db, batchID, 4, i32(4), addr(0, 4), 0, 3)
	crashBeforeCAS(t, svc)
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err == nil {
		t.Fatal("expected the simulated crash")
	}
	svc.commitHook = nil
	if seq, ref := snapState(t, db, batchID); seq != 2 || len(ref) != 32 {
		t.Fatalf("DB advanced despite the crash: seq=%d", seq)
	}
	orphanHead, _, _ := sink.ReadHead(ctx, batchID)
	if swarm.NewAddress(refBefore).Equal(orphanHead) {
		t.Fatal("no child segment was published")
	}
	// More reservations arrive before the restart: the recovery must advance to
	// the published child and then continue the remaining tail.
	insertItemRow(t, db, batchID, 5, i32(5), addr(0, 5), 0, 4)
	insertItemRow(t, db, batchID, 6, i32(6), addr(0, 6), 0, 5)

	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, MaxSegmentEntries: 2, Now: time.Now})
	if _, err := sn2.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("recover later segment: %v", err)
	}
	segs := chainSegments(t, ctx, sink, batchID)
	if len(segs) != 3 {
		t.Fatalf("chain has %d segments, want 3 (root, adopted child, continued tail)", len(segs))
	}
	if prevOf(swarm.NewAddress(refBefore)) != segs[1].Previous {
		t.Fatal("recovered child is not rooted on the old cursor")
	}
	assertAddrsEqual(t, chainEntries(t, ctx, sink, batchID), dbAddrs(t, db, batchID))
	seq, ref := snapState(t, db, batchID)
	finalHead, _, _ := sink.ReadHead(ctx, batchID)
	if seq != 6 || !swarm.NewAddress(ref).Equal(finalHead) {
		t.Fatalf("final cursor = seq %d ref %x, head %s", seq, ref, finalHead)
	}
}

// TestReconcileUnrelatedNewerHeadZeroPending proves a newer, unrecognized head
// with no local pending tail fails closed before any publish: old local state
// never overwrites it.
func TestReconcileUnrelatedNewerHeadZeroPending(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6103)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	seq0, ref0 := snapState(t, db, batchID)

	// An unrelated newer head: a child-shaped segment that does not chain on the
	// local snapshot_ref and is not derived from the local reservation log.
	foreign, err := EncodeSegment(Segment{
		FirstSeq: uint64(seq0) + 1,
		Previous: prevOf(testSwarmAddr(0xEE)),
		BatchID:  batchID,
		Entries:  [][32]byte{addr(9, 1)},
	})
	if err != nil {
		t.Fatalf("encode foreign head: %v", err)
	}
	ref, err := sink.PutSegment(ctx, batchID, foreign)
	if err != nil {
		t.Fatalf("put foreign head: %v", err)
	}
	if err := sink.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatalf("publish foreign head: %v", err)
	}
	puts, pubs := sink.puts, sink.publishes

	// Restart: a fresh Service/Snapshotter over the restored older database sees
	// the newer head at startup and must refuse rather than republish cursor A.
	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	_, err = sn2.SnapshotBatch(ctx, batchID, true)
	if !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("refusal wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	head, _, _ := sink.ReadHead(ctx, batchID)
	if !head.Equal(ref) {
		t.Fatal("the foreign head was overwritten")
	}
	if seq, ref1 := snapState(t, db, batchID); seq != seq0 || string(ref1) != string(ref0) {
		t.Fatalf("DB moved on refusal: seq=%d", seq)
	}
}

// TestReconcileUnrelatedHeadWithPending proves a divergent head while there is a
// pending tail fails closed before any write.
func TestReconcileUnrelatedHeadWithPending(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6104)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	seq0, _ := snapState(t, db, batchID)
	insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)

	foreign, err := EncodeSegment(Segment{
		FirstSeq: uint64(seq0) + 1,
		Previous: prevOf(testSwarmAddr(0xEF)),
		BatchID:  batchID,
		Entries:  [][32]byte{addr(9, 2)},
	})
	if err != nil {
		t.Fatalf("encode foreign head: %v", err)
	}
	ref, err := sink.PutSegment(ctx, batchID, foreign)
	if err != nil {
		t.Fatalf("put foreign head: %v", err)
	}
	if err := sink.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatalf("publish foreign head: %v", err)
	}
	puts, pubs := sink.puts, sink.publishes

	// A fresh Snapshotter (restart) must refuse: the divergent head is not our
	// deterministic child, so the pending tail is not written.
	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	_, err = sn2.SnapshotBatch(ctx, batchID, true)
	if !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("refusal wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	if seq, _ := snapState(t, db, batchID); seq != seq0 {
		t.Fatalf("DB moved on refusal: seq=%d", seq)
	}
}

// TestReconcileMalformedHeadFailsClosed proves a head whose bytes do not decode
// fails closed before any write.
func TestReconcileMalformedHeadFailsClosed(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6105)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	seq0, _ := snapState(t, db, batchID)

	ref, err := sink.PutSegment(ctx, batchID, []byte("not a snapshot segment"))
	if err != nil {
		t.Fatalf("put malformed head: %v", err)
	}
	if err := sink.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatalf("publish malformed head: %v", err)
	}
	puts, pubs := sink.puts, sink.publishes

	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	_, err = sn2.SnapshotBatch(ctx, batchID, true)
	if !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("refusal wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	if seq, _ := snapState(t, db, batchID); seq != seq0 {
		t.Fatalf("DB moved on refusal: seq=%d", seq)
	}
}
