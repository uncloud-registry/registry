package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
// control plane is a single instance); a second process is detected by the
// compare-and-swap, which protects the database but not the published head, so
// a lost swap re-publishes the database's ref (best effort).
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
// ahead of snapshot_seq; the next run re-reads the same entries and writes a
// segment whose Previous is the OLD database ref, then publishes it. Any
// segment not on that chain is unreachable from the head. With a
// content-addressed sink the repaired segment is byte-identical to the one
// already published, so the head reference itself is unchanged and the database
// simply catches up.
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
	if pending == 0 {
		// Nothing to write, but the head may lag the database: a restore that
		// committed and then failed to publish its marker leaves snapshot_ref
		// on a segment the head cannot reach. Publishing snapshot_ref is
		// safe under the single-writer assumption: re-publishing the same ref is a
		// no-op, and nothing else advances the head. With two writers a stale
		// snapshot_ref could overwrite a newer head, which that assumption rules out.
		if snapRef != nil && !(sb.verified && sb.verifiedRef == *snapRef) {
			head, ok, err := s.sink.ReadHead(ctx, batchID)
			if err != nil {
				return SnapshotResult{}, fmt.Errorf("stamper: snapshot: read head: %w", err)
			}
			if !ok || !head.Equal(swarm.NewAddress(snapRef[:])) {
				if err := s.sink.PublishHead(ctx, batchID, swarm.NewAddress(snapRef[:])); err != nil {
					return SnapshotResult{}, fmt.Errorf("stamper: snapshot: heal head: %w", err)
				}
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
		if err := s.sink.PublishHead(ctx, batchID, ref); err != nil {
			return result, fmt.Errorf("stamper: snapshot: publish head: %w", err)
		}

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
				int64(newSeq), ref.Bytes(), batchID[:], int64(curSeq), oldRefArg)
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
			if errors.Is(updateErr, ErrSnapshotConflict) {
				updateErr = s.repairHead(ctx, batchID, updateErr)
			}
			return result, updateErr
		}

		curSeq = newSeq
		var nextRef [32]byte
		copy(nextRef[:], ref.Bytes())
		curRef = &nextRef
		result.Segments++
		result.Entries += segLen
		result.Head = ref
		result.SnapshotSeq = newSeq
		remaining -= segLen
	}
	sb.lastSnapshot = s.opts.Now()
	return result, nil
}

// repairHead runs after a lost compare-and-swap: this call already published its
// segment, so the head may now disagree with the database. The database is the
// authority; re-publish its ref so the head matches it. Best effort: a failure
// is joined to the conflict and the next run's conflict path retries.
func (s *Snapshotter) repairHead(ctx context.Context, batchID [32]byte, conflict error) error {
	_, _, ref, err := s.loadBatch(ctx, batchID)
	if err != nil || ref == nil {
		return errors.Join(conflict, err)
	}
	if perr := s.sink.PublishHead(ctx, batchID, swarm.NewAddress(ref[:])); perr != nil {
		return errors.Join(conflict, fmt.Errorf("stamper: snapshot: repair head: %w", perr))
	}
	return conflict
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
