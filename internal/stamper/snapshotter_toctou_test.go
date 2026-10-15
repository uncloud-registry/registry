package stamper

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// These tests drive the production seams the 3.9b review flagged: each simulates
// a second writer moving the authenticated head at the exact instant between a
// reconciliation read and the irreversible transition that follows it. The
// snapshotter must revalidate the exact observed head immediately before the
// transition and fail closed with ErrSnapshotHeadConflict, leaving the newer
// head and the database untouched. They are TOCTOU detection under the enforced
// one-writer-per-batch invariant, not a claim of distributed atomic CAS.

// seamSink runs fire immediately before the Nth ReadHead after arming, so a test
// can change the head at an exact reconciliation seam. Writes the callback makes
// through raw bypass the call counters, so assertions isolate the Snapshotter's
// own PutSegment/PublishHead.
type seamSink struct {
	*countingSink
	raw   *MemorySink
	mu    sync.Mutex
	reads int
	at    int
	fire  func()
}

func newSeamSink() (*seamSink, *countingSink) {
	raw := &MemorySink{}
	count := &countingSink{MemorySink: raw}
	return &seamSink{countingSink: count, raw: raw}, count
}

func (s *seamSink) ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error) {
	s.mu.Lock()
	s.reads++
	n := s.reads
	do := s.fire != nil && n == s.at
	s.mu.Unlock()
	if do {
		s.fire()
	}
	return s.raw.ReadHead(ctx, batchID)
}

// arm resets the read counter and fires fire immediately before the atRead-th
// ReadHead (1-based) from this point on.
func (s *seamSink) arm(atRead int, fire func()) {
	s.mu.Lock()
	s.reads = 0
	s.at = atRead
	s.fire = fire
	s.mu.Unlock()
}

// TestSnapshotPublishRevalidationRefusesConcurrentWinner is the normal-segment
// timeline (P1 snapshotter.go:269): writer B publishes and commits a newer child
// after A reconciles but before A publishes. A must revalidate the head
// immediately before its publish and refuse, leaving B's head and cursor intact.
func TestSnapshotPublishRevalidationRefusesConcurrentWinner(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(8801)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	sink, count := newSeamSink()
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})

	var bHead swarm.Address
	sink.arm(2, func() {
		data := mustEncode(t, Segment{
			BatchID:  batchID,
			FirstSeq: 1,
			Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
			Entries:  [][32]byte{addr(7, 1), addr(7, 2)},
		})
		ref, err := sink.raw.PutSegment(ctx, batchID, data)
		if err != nil {
			t.Fatalf("B put: %v", err)
		}
		if err := sink.raw.PublishHead(ctx, batchID, ref); err != nil {
			t.Fatalf("B publish: %v", err)
		}
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 2, snapshot_ref = ? where batch_id = ?`,
			ref.Bytes(), batchID[:]); err != nil {
			t.Fatalf("B commit: %v", err)
		}
		bHead = ref
	})

	if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if got := atomic.LoadInt32(&count.publishes); got != 0 {
		t.Fatalf("A published %d times, want 0", got)
	}
	if got := atomic.LoadInt32(&count.puts); got != 1 {
		t.Fatalf("A puts = %d, want 1 (the immutable unreachable put is allowed)", got)
	}
	head, _, _ := sink.raw.ReadHead(ctx, batchID)
	if !head.Equal(bHead) {
		t.Fatalf("B's newer head was overwritten: %s", head)
	}
	if seq, ref := snapState(t, db, batchID); seq != 2 || !swarm.NewAddress(ref).Equal(bHead) {
		t.Fatalf("DB = seq %d ref %x, want B's seq 2 ref %s", seq, ref, bHead)
	}
}

// TestSnapshotHealRevalidationRefusesAppearingHead is the heal timeline (P1
// snapshotter.go:224): reconciliation accepts an absent head, then another
// writer publishes one before the unconditional heal publish. A must revalidate
// and refuse, preserving the appearing head.
func TestSnapshotHealRevalidationRefusesAppearingHead(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(8802)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	// A committed local cursor (e.g. a restore that committed but never
	// published) with no head for the batch.
	committed := testAddr(0x5A)
	if _, err := db.Exec(`update stamp_batches set snapshot_seq = 2, snapshot_ref = ? where batch_id = ?`,
		committed[:], batchID[:]); err != nil {
		t.Fatalf("seed committed cursor: %v", err)
	}

	sink, count := newSeamSink()
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})

	appeared := testSwarmAddr(0xC3)
	sink.arm(2, func() {
		if err := sink.raw.PublishHead(ctx, batchID, appeared); err != nil {
			t.Fatalf("appearing publish: %v", err)
		}
	})

	if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if got := atomic.LoadInt32(&count.publishes); got != 0 {
		t.Fatalf("heal published %d times, want 0", got)
	}
	head, _, _ := sink.raw.ReadHead(ctx, batchID)
	if !head.Equal(appeared) {
		t.Fatalf("appearing head was overwritten: %s", head)
	}
	if seq, ref := snapState(t, db, batchID); seq != 2 || string(ref) != string(committed[:]) {
		t.Fatalf("DB moved on refusal: seq=%d ref=%x", seq, ref)
	}
}

// TestSnapshotChildAdoptionRevalidationRefusesChangedHead is the
// deterministic-child timeline (P2 snapshotter.go:404): the head changes after
// the child is validated but before the cursor CAS adopts it. A must refuse
// before the CAS, must not mark the stale child verified, and must leave the
// newer head.
func TestSnapshotChildAdoptionRevalidationRefusesChangedHead(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(8803)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	sink, count := newSeamSink()
	if _, err := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now}).
		SnapshotBatch(ctx, batchID, true); err != nil {
		t.Fatalf("initial snapshot: %v", err)
	}
	seq0, ref0 := snapState(t, db, batchID)

	// Two more reservations and the deterministic child a crashed writer would
	// have published, rooted on the committed cursor.
	insertItemRow(t, db, batchID, 3, i32(3), addr(0, 3), 0, 2)
	insertItemRow(t, db, batchID, 4, i32(4), addr(0, 4), 0, 3)
	child := mustEncode(t, Segment{
		BatchID:  batchID,
		FirstSeq: uint64(seq0) + 1,
		Previous: prevOf(swarm.NewAddress(ref0)),
		Entries:  dbAddrs(t, db, batchID)[2:4],
	})
	childRef, err := sink.raw.PutSegment(ctx, batchID, child)
	if err != nil {
		t.Fatalf("put child: %v", err)
	}
	if err := sink.raw.PublishHead(ctx, batchID, childRef); err != nil {
		t.Fatalf("publish child: %v", err)
	}

	svc2 := NewService(db, Options{})
	sn2 := NewSnapshotter(svc2, sink, SnapshotOptions{Every: 1, Now: time.Now})

	var bHead swarm.Address
	sink.arm(2, func() {
		data := mustEncode(t, Segment{
			BatchID:  batchID,
			FirstSeq: uint64(seq0) + 1,
			Previous: prevOf(swarm.NewAddress(ref0)),
			Entries:  [][32]byte{addr(9, 9)},
		})
		ref, err := sink.raw.PutSegment(ctx, batchID, data)
		if err != nil {
			t.Fatalf("B put: %v", err)
		}
		if err := sink.raw.PublishHead(ctx, batchID, ref); err != nil {
			t.Fatalf("B publish: %v", err)
		}
		bHead = ref
	})

	puts := atomic.LoadInt32(&count.puts)
	pubs := atomic.LoadInt32(&count.publishes)

	if _, err := sn2.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	if atomic.LoadInt32(&count.puts) != puts || atomic.LoadInt32(&count.publishes) != pubs {
		t.Fatalf("adoption wrote: puts %d->%d publishes %d->%d",
			puts, atomic.LoadInt32(&count.puts), pubs, atomic.LoadInt32(&count.publishes))
	}
	if seq, ref := snapState(t, db, batchID); seq != seq0 || string(ref) != string(ref0) {
		t.Fatalf("stale child was CAS-adopted: seq=%d ref=%x", seq, ref)
	}
	if sb := svc2.snapshotBatchFor(batchID); sb.verified {
		t.Fatal("the changed head's child was marked verified")
	}
	head, _, _ := sink.raw.ReadHead(ctx, batchID)
	if !head.Equal(bHead) {
		t.Fatalf("B's newer head was overwritten: %s", head)
	}
}

// TestSnapshotMalformedHeadRefFailsClosed proves short, long and all-zero head
// references fail closed with ErrSnapshotHeadConflict before any PutSegment,
// PublishHead or CAS.
func TestSnapshotMalformedHeadRefFailsClosed(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		ref  []byte
	}{
		{"short", []byte{0x01}},
		{"long", make([]byte, swarm.HashSize+1)},
		{"zero", make([]byte, swarm.HashSize)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newIssuerTestDB(t)
			batchID := i32(8804)
			insertBatchRow(t, db, batchID, 20, nil)
			seedItems(t, db, batchID, 2)

			sink, count := newSeamSink()
			if err := sink.raw.PublishHead(ctx, batchID, swarm.NewAddress(tc.ref)); err != nil {
				t.Fatalf("seed malformed head: %v", err)
			}
			sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
			if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
				t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
			}
			if got := atomic.LoadInt32(&count.puts); got != 0 {
				t.Fatalf("malformed head wrote %d puts", got)
			}
			if got := atomic.LoadInt32(&count.publishes); got != 0 {
				t.Fatalf("malformed head wrote %d publishes", got)
			}
			if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
				t.Fatalf("malformed head moved DB: seq=%d ref=%x", seq, ref)
			}
		})
	}
}

// padSink answers ReadSegment for a short, non-canonical head reference by
// returning a genuine older segment, which is the only way to drive the old
// zero-padding copy in restoreMarkerPredecessor. Everything else falls through
// to MemorySink.
type padSink struct {
	*MemorySink
	extra map[string][]byte
}

func (p *padSink) ReadSegment(_ context.Context, ref swarm.Address) ([]byte, error) {
	if data, ok := p.extra[string(ref.Bytes())]; ok {
		return append([]byte(nil), data...), nil
	}
	return p.MemorySink.ReadSegment(context.Background(), ref)
}

// TestSnapshotShortHeadCannotZeroPadIntoMarkerPrevious pins P2
// snapshotter.go:456: a one-byte head whose bytes zero-pad to a committed
// restore marker's Previous must not authorise a heal. The strict head
// validation refuses it before the fixed-size copy that would have zero-padded
// it. On the old code the zero-pad matched and the marker was published over the
// head.
func TestSnapshotShortHeadCannotZeroPadIntoMarkerPrevious(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(8805)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)

	base := &MemorySink{}
	sink := &padSink{MemorySink: base, extra: map[string][]byte{}}

	// The committed local cursor is a restore marker whose Previous is 0x01
	// followed by 31 zero bytes, sitting at snapshot_seq 2.
	var prev [32]byte
	prev[0] = 0x01
	markerRef, err := base.PutSegment(ctx, batchID, mustEncode(t, Segment{
		BatchID:  batchID,
		FirstSeq: 3,
		Previous: prev,
		Restore:  true,
		Advance:  1,
	}))
	if err != nil {
		t.Fatalf("put marker: %v", err)
	}
	if _, err := db.Exec(`update stamp_batches set snapshot_seq = 2, snapshot_ref = ? where batch_id = ?`,
		markerRef.Bytes(), batchID[:]); err != nil {
		t.Fatalf("seed cursor: %v", err)
	}

	// The remote head is only one byte, and a genuine older segment is served
	// for it so reconciliation reaches the ancestry check.
	shortHead := swarm.NewAddress([]byte{0x01})
	sink.extra[string(shortHead.Bytes())] = mustEncode(t, Segment{
		BatchID:  batchID,
		FirstSeq: 1,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  [][32]byte{addr(0, 1)},
	})
	if err := base.PublishHead(ctx, batchID, shortHead); err != nil {
		t.Fatalf("publish short head: %v", err)
	}

	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})
	if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotHeadConflict) {
		t.Fatalf("err = %v, want ErrSnapshotHeadConflict", err)
	}
	head, _, _ := base.ReadHead(ctx, batchID)
	if !head.Equal(shortHead) {
		t.Fatalf("short head was overwritten by a zero-padded heal: %s", head)
	}
	if seq, ref := snapState(t, db, batchID); seq != 2 || string(ref) != string(markerRef.Bytes()) {
		t.Fatalf("DB moved on refusal: seq=%d ref=%x", seq, ref)
	}
}

// shortPutSink returns a non-canonical reference from PutSegment to prove the
// snapshotter validates a put reference before publishing or CAS-advancing it.
type shortPutSink struct{ *MemorySink }

func (s *shortPutSink) PutSegment(_ context.Context, _ [32]byte, _ []byte) (swarm.Address, error) {
	return swarm.NewAddress([]byte{0xAA}), nil
}

// TestSnapshotInvalidPutSegmentRefFailsClosed proves a malformed PutSegment
// reference is refused before PublishHead and the cursor CAS.
func TestSnapshotInvalidPutSegmentRefFailsClosed(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	batchID := i32(8806)
	insertBatchRow(t, db, batchID, 20, nil)
	seedItems(t, db, batchID, 2)
	sink := &shortPutSink{MemorySink: &MemorySink{}}
	sn := NewSnapshotter(NewService(db, Options{}), sink, SnapshotOptions{Every: 1, Now: time.Now})

	if _, err := sn.SnapshotBatch(ctx, batchID, true); !errors.Is(err, ErrSnapshotState) {
		t.Fatalf("err = %v, want ErrSnapshotState", err)
	}
	if _, ok, _ := sink.ReadHead(ctx, batchID); ok {
		t.Fatal("a malformed PutSegment ref was published")
	}
	if seq, ref := snapState(t, db, batchID); seq != 0 || ref != nil {
		t.Fatalf("malformed put ref moved DB: seq=%d ref=%x", seq, ref)
	}
}
