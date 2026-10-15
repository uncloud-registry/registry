package stamper

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"math/rand"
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

// TestReconcileHostileHeadOverflowFailsClosed proves a remote head whose claimed
// sequence span overflows uint64 is refused before any classification. FirstSeq
// MaxUint64 with two entries wraps FirstSeq+len-1 to a tiny number that a
// sequence-only "at or behind" check would accept and heal over.
func TestReconcileHostileHeadOverflowFailsClosed(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6110)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	seq0, _ := snapState(t, db, batchID)

	hostile, err := EncodeSegment(Segment{
		FirstSeq: math.MaxUint64,
		Previous: prevOf(testSwarmAddr(0xAB)),
		BatchID:  batchID,
		Entries:  [][32]byte{addr(9, 1), addr(9, 2)},
	})
	if err != nil {
		t.Fatalf("encode hostile head: %v", err)
	}
	ref, err := sink.PutSegment(ctx, batchID, hostile)
	if err != nil {
		t.Fatalf("put hostile head: %v", err)
	}
	if err := sink.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatalf("publish hostile head: %v", err)
	}
	puts, pubs := sink.puts, sink.publishes

	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn2.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("refusal wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(ref) {
		t.Fatal("the hostile head was overwritten")
	}
	if seq, _ := snapState(t, db, batchID); seq != seq0 {
		t.Fatalf("DB moved on refusal: seq=%d", seq)
	}
}

// TestReconcileHostileHeadZeroMarkerFailsClosed proves a zero-FirstSeq empty
// marker is refused before its FirstSeq-1 subtraction can underflow. It is
// planted as the committed local snapshot_ref with the remote head left on a
// genuine older segment; the sequence-only check would heal the head away.
func TestReconcileHostileHeadZeroMarkerFailsClosed(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(6111)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	svc := NewService(db, Options{})
	sink := &countingSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(svc, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	_, oldRef := snapState(t, db, batchID)
	oldHead := swarm.NewAddress(oldRef)

	valid, err := EncodeSegment(Segment{
		FirstSeq: 1,
		Previous: prevOf(oldHead),
		Restore:  true,
		Advance:  1,
		BatchID:  batchID,
	})
	if err != nil {
		t.Fatalf("encode marker: %v", err)
	}
	zero := append([]byte(nil), valid...)
	putU64(zero, segmentFirstSeqOff, 0) // hostile: zero FirstSeq with no entries
	markerRef, err := sink.PutSegment(ctx, batchID, zero)
	if err != nil {
		t.Fatalf("put hostile marker: %v", err)
	}
	if _, err := db.Exec(`update stamp_batches set snapshot_ref = ? where batch_id = ?`, markerRef.Bytes(), batchID[:]); err != nil {
		t.Fatalf("set local cursor: %v", err)
	}
	puts, pubs := sink.puts, sink.publishes

	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn2.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if sink.puts != puts || sink.publishes != pubs {
		t.Fatalf("refusal wrote: puts %d->%d publishes %d->%d", puts, sink.puts, pubs, sink.publishes)
	}
	if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(oldHead) {
		t.Fatal("the older head was overwritten")
	}
}

// TestSegmentLastSeqRejectsHostileArithmetic pins the checked sequence-span
// arithmetic directly: a zero FirstSeq cannot underflow and a full-width
// FirstSeq plus entries cannot overflow.
func TestSegmentLastSeqRejectsHostileArithmetic(t *testing.T) {
	if _, err := segmentLastSeq(Segment{FirstSeq: 0}); err == nil {
		t.Fatal("zero FirstSeq with no entries must be rejected (underflow)")
	}
	if _, err := segmentLastSeq(Segment{FirstSeq: math.MaxUint64, Entries: [][32]byte{{1}, {2}}}); err == nil {
		t.Fatal("MaxUint64 with two entries must be rejected (overflow)")
	}
	if got, err := segmentLastSeq(Segment{FirstSeq: math.MaxUint64, Entries: [][32]byte{{1}}}); err != nil || got != math.MaxUint64 {
		t.Fatalf("single-entry MaxUint64 = (%d, %v), want (MaxUint64, nil)", got, err)
	}
	if got, err := segmentLastSeq(Segment{FirstSeq: 5}); err != nil || got != 4 {
		t.Fatalf("empty marker last = (%d, %v), want (4, nil)", got, err)
	}
}

// TestReconcileRestoreMarkerPredecessorHeals is the positive control for the one
// legitimate local-ahead window: a restore that committed its marker but failed
// to publish it is healed to the committed marker, because the marker proves the
// older remote head is its direct predecessor.
func TestReconcileRestoreMarkerPredecessorHeals(t *testing.T) {
	ctx := context.Background()
	batchID := i32(6112)
	const depth = 20
	rng := rand.New(rand.NewSource(41))
	items := buildRestoreItems(rng, 120, 4)
	sink := snapshotInto(t, batchID, depth, items)
	origHead, _, _ := sink.ReadHead(ctx, batchID)

	failPublish := true
	sink.BeforePublish = func(context.Context) error {
		if failPublish {
			return errors.New("publish down")
		}
		return nil
	}
	db, _ := newIssuerTestDBAt(t)
	insertBatchRow(t, db, batchID, depth, nil)
	svc := NewService(db, Options{})
	res, err := svc.RestoreBatch(ctx, sink, batchID, RestoreOptions{})
	if !errors.Is(err, ErrRestoreHeadStale) {
		t.Fatalf("want ErrRestoreHeadStale, got %v", err)
	}
	if head, _, _ := sink.ReadHead(ctx, batchID); !head.Equal(origHead) {
		t.Fatal("head moved despite the failed publish")
	}
	failPublish = false

	svc2 := NewService(db, Options{})
	sn := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("snapshot with nothing pending: %v", err)
	}
	head, _, _ := sink.ReadHead(ctx, batchID)
	if !head.Equal(swarm.NewAddress(res.Head[:])) {
		t.Fatalf("head %x was not healed to the marker %x", head.Bytes(), res.Head)
	}
}
