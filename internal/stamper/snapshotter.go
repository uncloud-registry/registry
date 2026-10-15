package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Snapshot sentinels. Snapshot errors never include entry bytes.
var (
	// ErrSnapshotGap means the reservation log has a hole where a contiguous
	// sequence was expected; nothing was written for that segment.
	ErrSnapshotGap = errors.New("stamper: snapshot gap in reservation log")
	// ErrSnapshotConflict means the batch row was advanced by another writer
	// between the read and the compare-and-swap; nothing was overwritten.
	ErrSnapshotConflict = errors.New("stamper: snapshot state changed concurrently")
	// ErrSnapshotState means a stored invariant does not hold (for example
	// snapshot_ref set while snapshot_seq is zero).
	ErrSnapshotState = errors.New("stamper: snapshot state invariant violated")
	// ErrSnapshotHeadConflict means the authenticated remote head does not
	// reconcile with the local cursor: it is neither absent, nor the local
	// snapshot_ref, nor exactly one deterministic publish-before-CAS child of
	// it, nor the authenticated direct predecessor of a committed local restore
	// marker. Nothing was written or published.
	ErrSnapshotHeadConflict = errors.New("stamper: snapshot head does not match the local cursor")
)

// SnapshotOptions tunes a Snapshotter. Zero values take the documented default.
type SnapshotOptions struct {
	Every             uint64        // default 8192
	Interval          time.Duration // default 10m
	MaxSegmentEntries int           // default 8192
	// CompactSegmentEntries is the largest entry count CompactBatch merges a
	// run of entry segments into; default DefaultCompactSegmentEntries. It must
	// be at least MaxSegmentEntries so merging never has to split a segment.
	CompactSegmentEntries int
	// CompactMaxEntries bounds the chain CompactBatch will hold in memory (the
	// chain, its plan and two replays); default 1<<23, like RestoreOptions. A
	// longer chain is refused with ErrCompact and left untouched.
	CompactMaxEntries uint64
	Now               func() time.Time
	// OnError, when non-nil, is called by Run for each failure it records. A
	// per-batch failure passes that batch's ID; a failure listing the batches
	// passes the zero ID.
	OnError func(batchID [32]byte, err error)
	// CompactEvery, when > 0, makes Run call CompactBatch for every listed
	// batch on every N-th tick. Zero disables compaction in the loop.
	CompactEvery int
}

// SnapshotResult reports what one SnapshotBatch call wrote.
type SnapshotResult struct {
	Segments    int
	Entries     uint64
	Head        swarm.Address
	SnapshotSeq uint64
}

// snapshotBatch is the in-memory, per-batch snapshot state held on the Service.
// Its mutex serialises snapshotting for that batch so two callers on one Service
// never fork the chain. Snapshotting assumes ONE writer process per batch (the
// control plane is a single instance); a lost compare-and-swap means that
// assumption was violated, so the call fails closed with ErrSnapshotConflict and
// never republishes a head.
type snapshotBatch struct {
	mu           sync.Mutex
	touched      bool
	lastSnapshot time.Time
	// verifiedRef is the snapshot_ref this process last saw (or made) the sink
	// head equal to, so an idle batch costs no sink read per loop tick. Under
	// the single-writer assumption nothing else moves the head; any other
	// snapshot_ref value, or a failed publish, leaves it unset and the next
	// call reads the head again.
	verified    bool
	verifiedRef [32]byte
}

// Snapshotter writes append-only snapshot segments for batches on a Service.
// It is safe for concurrent use; SnapshotBatch serialises per batch.
type Snapshotter struct {
	svc  *Service
	sink SegmentSink
	opts SnapshotOptions

	// planner builds a compaction plan; nil means PlanCompaction. A test seam on
	// the instance (no package-level mutable state).
	planner func([]Segment, int) ([]Segment, error)

	// Per-batch state lives on the Service so every Snapshotter on one Service
	// shares one lock per batch (see Service.snapshotBatchFor).
}

// NewSnapshotter builds a Snapshotter, filling in the option defaults.
func NewSnapshotter(svc *Service, sink SegmentSink, opts SnapshotOptions) *Snapshotter {
	if opts.Every == 0 {
		opts.Every = 8192
	}
	// With a tail bound, a snapshot must be due before Reserve starts refusing,
	// or nothing would drain the tail until the interval elapsed. Due at half
	// the bound leaves room for one in-flight request.
	if mt := svc.maxTail; mt > 0 {
		half := mt / 2
		if half == 0 {
			half = 1
		}
		if opts.Every > half {
			opts.Every = half
		}
	}
	if opts.Interval <= 0 {
		opts.Interval = 10 * time.Minute
	}
	if opts.MaxSegmentEntries <= 0 {
		opts.MaxSegmentEntries = 8192
	}
	if opts.CompactSegmentEntries <= 0 {
		opts.CompactSegmentEntries = DefaultCompactSegmentEntries
	}
	// A compaction input segment is at most MaxSegmentEntries entries, so the
	// cap must be at least that: otherwise merging would have to split one
	// segment into several and could return more segments than it was given.
	if opts.CompactMaxEntries == 0 {
		opts.CompactMaxEntries = DefaultRestoreMaxEntries
	}
	if opts.CompactSegmentEntries < opts.MaxSegmentEntries {
		opts.CompactSegmentEntries = opts.MaxSegmentEntries
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	// The restore guard needs the same sink the snapshotter writes to. Adopt it
	// when the Service was built without Heads, so wiring a Snapshotter can
	// never leave Reserve unguarded. The swap is atomic, so it is safe even with
	// concurrent Reserve calls. The head reader MUST be the canonical sink, the
	// one RestoreBatch restores from: a different sink would let the guard
	// consult the wrong head.
	if hr, ok := sink.(HeadReader); ok {
		svc.adoptHeadReader(hr)
	}
	return &Snapshotter{svc: svc, sink: sink, opts: opts}
}

// acquire returns the per-batch state with its mutex held. The map lock is
// released BEFORE waiting on the batch lock, so a long sink call for one batch
// never delays callers of other batches.
func (s *Snapshotter) acquire(batchID [32]byte) *snapshotBatch {
	sb := s.svc.snapshotBatchFor(batchID)
	sb.mu.Lock()
	return sb
}

// SnapshotBatch appends the pending reservations of one batch as segments and
// advances the batch's snapshot head. It writes nothing unless the batch is due
// (force, Every reached, or Interval elapsed with pending work) and never holds
// the Service's batch lock or write gate across a sink call.
//
// Ordering invariant: put segment, then publish head, then advance the
// database. A crash between the publish and the database update leaves the head
// ahead of snapshot_seq. The next run reconciles the authenticated head against
// the local cursor before writing: the already-published deterministic child is
// recognized (Previous/root, FirstSeq, parameters and entries match the local
// pending log) and the database cursor is CAS-advanced to it WITHOUT
// republishing, then any remaining tail is written. An older head is healed only
// when the committed local snapshot_ref proves it is the direct predecessor of a
// restore marker (the one legitimate local-ahead window). Any other divergent,
// malformed or merely sequence-similar head is refused with
// ErrSnapshotHeadConflict before any write, so older local state can never
// overwrite a newer remote head.
//
// TOCTOU invariant: production guarantees ONE Snapshotter writer per batch and
// process (the shared Service snapshotBatch lock), and Task 3.9c enforces one
// process per database. SegmentSink exposes no atomic compare-and-publish and
// Bee feeds give no usable CAS transaction with SQLite, so no cross-process
// atomic guarantee is claimed. Within that enforced single-writer contract every
// irreversible transition re-reads the authenticated head immediately before it
// and requires the exact state this call last observed (a segment put is
// immutable and unreachable, so it is harmless). If the head changed, the call
// fails closed with ErrSnapshotHeadConflict before that transition. This
// DETECTS an invariant violation; it is not represented as distributed atomic
// CAS.
func (s *Snapshotter) SnapshotBatch(ctx context.Context, batchID [32]byte, force bool) (SnapshotResult, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotResult{}, err
	}
	sb := s.acquire(batchID)
	defer sb.mu.Unlock()

	batch, snapSeq, snapRef, err := s.loadBatch(ctx, batchID)
	if err != nil {
		return SnapshotResult{}, err
	}

	maxSeq, err := s.maxSeq(ctx, batchID)
	if err != nil {
		return SnapshotResult{}, err
	}
	if maxSeq < 0 || uint64(maxSeq) < snapSeq {
		return SnapshotResult{}, fmt.Errorf("stamper: snapshot: max seq %d below snapshot_seq %d: %w", maxSeq, snapSeq, ErrSnapshotState)
	}
	pending := uint64(maxSeq) - snapSeq

	now := s.opts.Now()
	if !sb.touched {
		sb.touched = true
		sb.lastSnapshot = now
	}
	due := force || pending >= s.opts.Every || (pending > 0 && now.Sub(sb.lastSnapshot) >= s.opts.Interval)

	// Before publishing or healing, reconcile the authenticated remote head
	// with the local cursor. The head is only read when this call would act (a
	// pending write or a heal), so an idle, already-snapshotted batch still
	// costs at most one head read (the verified cache). Reconciliation retains
	// the exact head it observed (absent or canonical ref) so every irreversible
	// transition below can revalidate it first.
	needHeal := pending == 0 && snapRef != nil && !(sb.verified && sb.verifiedRef == *snapRef)
	needWrite := pending > 0 && due
	var observedHead *[32]byte
	if needHeal || needWrite {
		st, err := s.reconcileHead(ctx, sb, batchID, batch, snapSeq, snapRef, pending)
		if err != nil {
			return SnapshotResult{}, err
		}
		snapSeq, snapRef, pending, observedHead = st.seq, st.ref, st.pending, st.observedHead
	}

	if pending == 0 {
		// Nothing to write. The head was reconciled above: it is absent, equal
		// to the local cursor, or the authenticated predecessor of a committed
		// restore marker. Publishing the committed ref heals only that restore
		// window. Immediately before that irreversible publish, re-read the head
		// and require the exact state reconciliation observed: if it appeared or
		// moved since, another writer is active and the heal is refused before
		// any publish. Any other head, including a newer one, was refused inside
		// reconcileHead and can never be overwritten.
		if snapRef != nil && !(sb.verified && sb.verifiedRef == *snapRef) {
			if err := s.requireHead(ctx, batchID, observedHead); err != nil {
				return SnapshotResult{}, err
			}
			if err := s.sink.PublishHead(ctx, batchID, swarm.NewAddress(snapRef[:])); err != nil {
				return SnapshotResult{}, fmt.Errorf("stamper: snapshot: heal head: %w", err)
			}
			sb.verified, sb.verifiedRef = true, *snapRef
		}
		return SnapshotResult{}, nil
	}
	if !due {
		return SnapshotResult{}, nil
	}

	var result SnapshotResult
	curSeq := snapSeq
	curRef := snapRef
	// expectedHead is the exact head state this call last observed or published.
	// Every publish below revalidates it first. It starts as whatever
	// reconciliation observed (absent, the local cursor, an adopted child, or
	// the authenticated restore predecessor) and advances to our own published
	// ref after each successful publish.
	expectedHead := observedHead
	remaining := pending
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		segLen := remaining
		if max := uint64(s.opts.MaxSegmentEntries); max < segLen {
			segLen = max
		}
		addrs, err := s.readEntries(ctx, batchID, curSeq, int(segLen))
		if err != nil {
			return result, err
		}
		if uint64(len(addrs)) != segLen {
			return result, fmt.Errorf("stamper: snapshot: read %d of %d entries after seq %d: %w", len(addrs), segLen, curSeq, ErrSnapshotGap)
		}

		seg := Segment{BatchID: batchID, FirstSeq: curSeq + 1, Entries: addrs}
		if curRef == nil {
			seg.Root = &BatchParams{Depth: batch.Depth, BucketDepth: batch.BucketDepth, Immutable: batch.Immutable}
		} else {
			seg.Previous = *curRef
		}
		data, err := EncodeSegment(seg)
		if err != nil {
			return result, err
		}
		ref, err := s.sink.PutSegment(ctx, batchID, data)
		if err != nil {
			return result, fmt.Errorf("stamper: snapshot: put segment: %w", err)
		}
		// A PutSegment reference is about to become the head, so it must be a
		// canonical, non-zero 32-byte address: a malformed one could zero-pad
		// through a fixed-size copy and masquerade as a valid chained ref.
		refBytes, valid := strictRef(ref)
		if !valid {
			return result, fmt.Errorf("stamper: snapshot: put segment returned a non-canonical reference (length %d): %w", len(ref.Bytes()), ErrSnapshotState)
		}

		// The segment is immutable and unreachable until it is published, so the
		// put above is harmless. Immediately before the irreversible head
		// publish, revalidate the exact head state this call observed or last
		// published. A head that moved since means another writer is active: a
		// violation of the enforced one-writer-per-batch deployment invariant.
		// Refuse before overwriting it, and update expectedHead after a
		// successful publish. See the TOCTOU invariant on SnapshotBatch.
		if err := s.requireHead(ctx, batchID, expectedHead); err != nil {
			return result, err
		}
		if err := s.sink.PublishHead(ctx, batchID, ref); err != nil {
			return result, fmt.Errorf("stamper: snapshot: publish head: %w", err)
		}
		published := refBytes
		expectedHead = &published

		newSeq := curSeq + segLen
		var oldRefArg any
		if curRef != nil {
			oldRefArg = curRef[:]
		}
		if g := s.svc.writeGate; g != nil {
			g.Lock()
		}
		updateErr := s.svc.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
			res, err := c.ExecContext(ctx,
				`update stamp_batches set snapshot_seq = ?, snapshot_ref = ? where batch_id = ? and snapshot_seq = ? and snapshot_ref is ?`,
				int64(newSeq), refBytes[:], batchID[:], int64(curSeq), oldRefArg)
			if err != nil {
				return nil, err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return nil, err
			}
			if n != 1 {
				return nil, ErrSnapshotConflict
			}
			return nil, nil
		})
		if g := s.svc.writeGate; g != nil {
			g.Unlock()
		}
		if updateErr != nil {
			// Under the enforced one-writer-per-DB invariant a lost
			// compare-and-swap means another writer advanced the cursor, so the
			// invariant was violated. Fail closed with the conflict and leave
			// the observed head untouched: blindly republishing the database ref
			// could overwrite an unrecognized newer head. The revalidation above
			// guards remote transitions under that invariant; this is detection,
			// not distributed atomic CAS.
			return result, updateErr
		}

		curSeq = newSeq
		next := refBytes
		curRef = &next
		result.Segments++
		result.Entries += segLen
		result.Head = ref
		result.SnapshotSeq = newSeq
		remaining -= segLen
	}
	// The head is now our own last published segment and the database points at
	// it, so an idle follow-up call can skip the head read until the ref moves.
	if curRef != nil {
		sb.verified, sb.verifiedRef = true, *curRef
	}
	sb.lastSnapshot = s.opts.Now()
	return result, nil
}

// reconcileState is the local snapshot cursor after reconciling the
// authenticated remote head, plus the exact head state that was observed. The
// caller revalidates observedHead immediately before any irreversible head
// publish, so a head that changes after the read but before the transition is
// detected before it can be overwritten.
type reconcileState struct {
	seq     uint64
	ref     *[32]byte
	pending uint64
	// observedHead is the exact canonical head seen (nil when the head was
	// absent). Every publish along the reconciled cursor must first require the
	// head is still in this state.
	observedHead *[32]byte
}

// strictRef returns the fixed 32-byte form of ref and whether ref is a
// canonical, non-zero swarm reference. It is the single strictness gate for
// every authenticated head and every PutSegment reference: a short, long, empty
// or all-zero value is never a real content address, and copying one into a
// fixed-size array would zero-pad it and let it masquerade as a valid chained
// reference.
func strictRef(ref swarm.Address) ([32]byte, bool) {
	b := ref.Bytes()
	if len(b) != swarm.HashSize {
		return [32]byte{}, false
	}
	var r [32]byte
	copy(r[:], b)
	return r, r != [32]byte{}
}

// readHead reads the authenticated remote head and returns it only when it is
// absent (ok=false) or a canonical, non-zero 32-byte reference. A present but
// malformed head fails closed with ErrSnapshotHeadConflict, so it can never be
// copied, compared or used to adopt a stale child.
func (s *Snapshotter) readHead(ctx context.Context, batchID [32]byte) ([32]byte, bool, error) {
	head, ok, err := s.sink.ReadHead(ctx, batchID)
	if err != nil {
		return [32]byte{}, false, fmt.Errorf("stamper: snapshot: read head: %w", err)
	}
	if !ok {
		return [32]byte{}, false, nil
	}
	ref, valid := strictRef(head)
	if !valid {
		return [32]byte{}, false, fmt.Errorf("stamper: snapshot: head is not a canonical 32-byte reference (length %d): %w", len(head.Bytes()), ErrSnapshotHeadConflict)
	}
	return ref, true, nil
}

// requireHead re-reads the authenticated head and requires it to equal expected
// exactly: expected == nil demands the head is still absent, otherwise the head
// must still be the same canonical reference. This is the TOCTOU guard applied
// immediately before every irreversible head/state transition. Any change (or a
// malformed head) fails closed with ErrSnapshotHeadConflict and no transition.
func (s *Snapshotter) requireHead(ctx context.Context, batchID [32]byte, expected *[32]byte) error {
	head, ok, err := s.readHead(ctx, batchID)
	if err != nil {
		return err
	}
	switch {
	case expected == nil && !ok:
		return nil
	case expected == nil:
		return fmt.Errorf("stamper: snapshot: head appeared before the transition: %w", ErrSnapshotHeadConflict)
	case !ok:
		return fmt.Errorf("stamper: snapshot: head disappeared before the transition: %w", ErrSnapshotHeadConflict)
	case head != *expected:
		return fmt.Errorf("stamper: snapshot: head changed before the transition: %w", ErrSnapshotHeadConflict)
	}
	return nil
}

// reconcileHead reads the authenticated remote head and reconciles it with the
// local cursor before any publish or heal. It returns the (possibly advanced)
// cursor, the pending count, and the exact head state it observed. It accepts:
//
//   - no remote head: bootstrap or heal is safe;
//   - the head equals the local snapshot_ref: consistent;
//   - exactly one deterministic publish-before-CAS child: Previous/root,
//     FirstSeq, batch parameters and entry sequence match the local pending
//     reservation log. The database cursor is CAS-advanced to that already
//     published ref/seq WITHOUT republishing, and the caller continues any
//     remaining tail;
//   - a head at or behind the local cursor only when the committed local
//     snapshot_ref is a valid restore marker for this batch whose direct
//     predecessor is that head. RestoreBatch commits the marker before it
//     publishes the head, so this is the one legitimate local-ahead window: the
//     marker reference authenticates the ancestry and healing can never hide a
//     newer head.
//
// Anything else (an unrelated, malformed, multi-step-newer, content-mismatched
// or merely sequence-similar head) returns ErrSnapshotHeadConflict before any
// PutSegment or PublishHead, so an unrecognized head is never overwritten. The
// head's claimed sequence span is validated with checked arithmetic before it is
// classified. The head reference is validated as a canonical 32-byte value by
// readHead before any copy or use. Verifying the child and the marker uses
// ReadSegment + DecodeSegment and the local rows only: no network write is made
// merely to derive a reference.
func (s *Snapshotter) reconcileHead(ctx context.Context, sb *snapshotBatch, batchID [32]byte, batch Batch, snapSeq uint64, snapRef *[32]byte, pending uint64) (reconcileState, error) {
	noop := reconcileState{seq: snapSeq, ref: snapRef, pending: pending}
	head, ok, err := s.readHead(ctx, batchID)
	if err != nil {
		return noop, err
	}
	if !ok {
		return noop, nil
	}
	observed := &head
	noop.observedHead = observed
	if snapRef != nil && head == *snapRef {
		sb.verified, sb.verifiedRef = true, *snapRef
		return noop, nil
	}

	data, err := s.sink.ReadSegment(ctx, swarm.NewAddress(head[:]))
	if err != nil {
		return noop, fmt.Errorf("stamper: snapshot: read remote head segment: %w", ErrSnapshotHeadConflict)
	}
	seg, err := DecodeSegment(data, batchID)
	if err != nil {
		return noop, fmt.Errorf("stamper: snapshot: remote head is malformed: %w", ErrSnapshotHeadConflict)
	}
	// Validate the head's claimed sequence span before any classification. A
	// hostile FirstSeq or entry count must not wrap the comparison below.
	remoteLast, err := segmentLastSeq(seg)
	if err != nil {
		return noop, fmt.Errorf("stamper: snapshot: remote head sequence: %w: %w", ErrSnapshotHeadConflict, err)
	}

	// Exactly one deterministic publish-before-CAS child is the only head ahead
	// of the local cursor that may be adopted.
	if remoteLast > snapSeq && pending > 0 && !seg.Restore && seg.Advance == 0 && seg.FirstSeq == snapSeq+1 {
		max := uint64(s.opts.MaxSegmentEntries)
		l := uint64(len(seg.Entries))
		if l >= 1 && l <= max && l <= pending {
			shapeOK := false
			if snapRef == nil {
				shapeOK = seg.Root != nil && seg.Root.Depth == batch.Depth &&
					seg.Root.BucketDepth == batch.BucketDepth && seg.Root.Immutable == batch.Immutable
			} else {
				shapeOK = seg.Root == nil && seg.Previous == *snapRef
			}
			if shapeOK {
				entries, rerr := s.readEntries(ctx, batchID, snapSeq, int(l))
				if rerr != nil {
					return noop, rerr
				}
				if uint64(len(entries)) == l && entriesMatch(entries, seg.Entries) {
					// The validated child must still be the head immediately
					// before the cursor CAS adopts it. If another writer moved
					// the head, adopting and caching this now-stale child would
					// chain onto state that is no longer current, so refuse
					// before the CAS and without marking the ref verified.
					if err := s.requireHead(ctx, batchID, observed); err != nil {
						return noop, err
					}
					if err := s.advanceCursor(ctx, batchID, snapSeq, snapRef, snapSeq+l, swarm.NewAddress(head[:])); err != nil {
						return noop, err
					}
					sb.verified, sb.verifiedRef = true, head
					newSeq := snapSeq + l
					return reconcileState{seq: newSeq, ref: &head, pending: pending - l, observedHead: observed}, nil
				}
			}
		}
	}

	// Local-ahead heal window: only a committed restore marker authenticates an
	// older head as its direct predecessor. Sequence alone never authorises a
	// heal. Every other at-or-behind head is unrelated and must fail closed.
	if remoteLast <= snapSeq && snapRef != nil && s.restoreMarkerPredecessor(ctx, batchID, *snapRef, head, snapSeq) {
		return noop, nil
	}
	return noop, fmt.Errorf("stamper: snapshot: %w", ErrSnapshotHeadConflict)
}

// segmentLastSeq returns the last reservation sequence a segment covers, with
// checked arithmetic so a hostile FirstSeq or entry count cannot underflow or
// overflow uint64. A restore marker (no entries) sits at FirstSeq-1. A zero
// FirstSeq would underflow on that subtraction, so it is rejected; DecodeSegment
// already refuses it, and the check keeps the guard local to the arithmetic.
func segmentLastSeq(seg Segment) (uint64, error) {
	if seg.FirstSeq == 0 {
		return 0, badSegment("first seq is zero")
	}
	if len(seg.Entries) == 0 {
		return seg.FirstSeq - 1, nil
	}
	n := uint64(len(seg.Entries))
	if seg.FirstSeq > math.MaxUint64-(n-1) {
		return 0, badSegment("first seq %d with %d entries overflows the sequence span", seg.FirstSeq, n)
	}
	return seg.FirstSeq + n - 1, nil
}

// restoreMarkerPredecessor reports whether the batch's committed local
// snapshot_ref is a valid restore marker for this batch whose direct predecessor
// is head. The marker's reference authenticates the ancestry; its sequence and
// advance shape are checked against the local snapshot_seq with checked
// arithmetic. Only this exact relationship authorises healing an older head. head
// is already a validated canonical 32-byte reference (see readHead), so the
// comparison cannot be fooled by a short address zero-padding into previous.
func (s *Snapshotter) restoreMarkerPredecessor(ctx context.Context, batchID [32]byte, snapRef [32]byte, head [32]byte, snapSeq uint64) bool {
	data, err := s.sink.ReadSegment(ctx, swarm.NewAddress(snapRef[:]))
	if err != nil {
		return false
	}
	marker, err := DecodeSegment(data, batchID)
	if err != nil {
		return false
	}
	if !marker.Restore || marker.Root != nil || len(marker.Entries) != 0 {
		return false
	}
	if marker.Previous != head {
		return false
	}
	if snapSeq == math.MaxUint64 || marker.FirstSeq != snapSeq+1 {
		return false
	}
	return true
}

// entriesMatch reports whether two entry slices are element-wise equal.
func entriesMatch(a, b [][32]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// advanceCursor CAS-advances the batch cursor from (oldSeq, oldRef) to
// (newSeq, newRef) without republishing. A lost compare-and-swap returns
// ErrSnapshotConflict and leaves the winner's state intact.
func (s *Snapshotter) advanceCursor(ctx context.Context, batchID [32]byte, oldSeq uint64, oldRef *[32]byte, newSeq uint64, newRef swarm.Address) error {
	var oldRefArg any
	if oldRef != nil {
		oldRefArg = oldRef[:]
	}
	if g := s.svc.writeGate; g != nil {
		g.Lock()
	}
	updateErr := s.svc.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
		res, err := c.ExecContext(ctx,
			`update stamp_batches set snapshot_seq = ?, snapshot_ref = ? where batch_id = ? and snapshot_seq = ? and snapshot_ref is ?`,
			int64(newSeq), newRef.Bytes(), batchID[:], int64(oldSeq), oldRefArg)
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != 1 {
			return nil, ErrSnapshotConflict
		}
		return nil, nil
	})
	if g := s.svc.writeGate; g != nil {
		g.Unlock()
	}
	return updateErr
}

// loadBatch reads the batch parameters and the snapshot cursor. A missing row
// wraps ErrBatchUnknown; a violated snapshot_ref/snapshot_seq invariant wraps
// ErrSnapshotState.
func (s *Snapshotter) loadBatch(ctx context.Context, batchID [32]byte) (Batch, uint64, *[32]byte, error) {
	var depth, bucketDepth, immutable, snapSeq int64
	var ref []byte
	var refType string
	err := s.svc.db.QueryRowContext(ctx,
		`select depth, bucket_depth, immutable, snapshot_seq, snapshot_ref, typeof(snapshot_ref) from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&depth, &bucketDepth, &immutable, &snapSeq, &ref, &refType)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: %w", ErrBatchUnknown)
	}
	if err != nil {
		return Batch{}, 0, nil, err
	}
	if immutable != 1 {
		return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: immutable flag is %d: %w", immutable, ErrSnapshotState)
	}
	if snapSeq < 0 {
		return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: negative snapshot_seq %d: %w", snapSeq, ErrSnapshotState)
	}
	// A zero-length blob scans as nil, so NULL is told apart by SQLite's typeof.
	refNull := refType == "null"
	if !refNull && refType != "blob" {
		return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: snapshot_ref has type %s: %w", refType, ErrSnapshotState)
	}
	if refNull != (snapSeq == 0) {
		return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: snapshot_ref null=%v with snapshot_seq=%d: %w", refNull, snapSeq, ErrSnapshotState)
	}
	var refPtr *[32]byte
	if !refNull {
		if len(ref) != 32 {
			return Batch{}, 0, nil, fmt.Errorf("stamper: snapshot: snapshot_ref has length %d: %w", len(ref), ErrSnapshotState)
		}
		var r [32]byte
		copy(r[:], ref)
		refPtr = &r
	}
	b := Batch{ID: batchID, Depth: uint8(depth), BucketDepth: uint8(bucketDepth), Immutable: true}
	return b, uint64(snapSeq), refPtr, nil
}

// maxSeq returns max(seq) for the batch, or zero when it has no rows.
func (s *Snapshotter) maxSeq(ctx context.Context, batchID [32]byte) (int64, error) {
	var max int64
	if err := s.svc.db.QueryRowContext(ctx,
		`select coalesce(max(seq), 0) from stamp_items where batch_id = ?`, batchID[:]).Scan(&max); err != nil {
		return 0, err
	}
	return max, nil
}

// readEntries reads up to limit addresses after fromSeq into memory and closes
// the cursor before returning, so no read cursor is held across the sink call.
// A non-contiguous seq wraps ErrSnapshotGap.
func (s *Snapshotter) readEntries(ctx context.Context, batchID [32]byte, fromSeq uint64, limit int) ([][32]byte, error) {
	rows, err := s.svc.db.QueryContext(ctx,
		`select seq, addr from stamp_items where batch_id = ? and seq > ? order by seq limit ?`,
		batchID[:], int64(fromSeq), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([][32]byte, 0, limit)
	var i uint64
	for rows.Next() {
		var seq int64
		var raw []byte
		if err := rows.Scan(&seq, &raw); err != nil {
			return nil, err
		}
		if seq != int64(fromSeq)+1+int64(i) {
			return nil, fmt.Errorf("stamper: snapshot: seq %d is not %d: %w", seq, int64(fromSeq)+1+int64(i), ErrSnapshotGap)
		}
		if len(raw) != 32 {
			return nil, fmt.Errorf("stamper: snapshot: addr has length %d: %w", len(raw), ErrSnapshotGap)
		}
		var a [32]byte
		copy(a[:], raw)
		out = append(out, a)
		i++
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
