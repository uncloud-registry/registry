package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// DefaultRestoreMargin is the per-bucket advance a restore marker applies when
// RestoreOptions.Margin is zero. A restore replays the snapshot only; the
// unsnapshotted tail (lost reservations) is not replayed, so every bucket is
// advanced by the margin to keep the restored counters at or above the true
// pre-wipe counters for any tail no larger than the margin in one bucket. The
// margin is persisted as a stamp_floors row so it survives a restart.
const DefaultRestoreMargin uint16 = 3

// restoreInsertChunk bounds how many stamp_items rows one multi-row INSERT
// statement carries before the next statement starts.
const restoreInsertChunk = 500

// restoreInsertColumns is the number of bound parameters per row tuple.
const restoreInsertColumns = 6

// DefaultRestoreMaxEntries bounds the chain walk when RestoreOptions.MaxEntries
// is zero: 1<<23 entries is far above any realistic snapshot chain while still
// capping the memory one restore replays.
const DefaultRestoreMaxEntries = 1 << 23

// ErrRestore is wrapped by every RestoreBatch failure.
var ErrRestore = errors.New("stamper: restore failed")

// ErrRestoreHeadStale is returned (wrapped, together with ErrRestore) when a
// restore committed to the database but could not publish the sink head. The
// database is fully restored and consistent; only the sink head is stale, until
// the next SnapshotBatch writes a segment whose Previous is the committed
// snapshot_ref and so heals the head.
var ErrRestoreHeadStale = errors.New("stamper: restore head stale after commit")

// RestoreOptions tunes one RestoreBatch. Margin 0 takes DefaultRestoreMargin.
// MaxSegments 0 takes WalkChain's default; MaxEntries 0 takes
// DefaultRestoreMaxEntries.
type RestoreOptions struct {
	Margin      uint16
	MaxSegments int
	MaxEntries  uint64
}

// RestoreResult reports what one RestoreBatch wrote. Margin is the advance that
// was actually applied; callers log it.
type RestoreResult struct {
	Rows    int
	LastSeq uint64
	Margin  uint16
	Head    [32]byte
}

// restoreError wraps inner (possibly nil) and always ErrRestore.
func restoreError(inner error, format string, args ...any) error {
	msg := fmt.Sprintf(format, args...)
	if inner == nil {
		return fmt.Errorf("stamper: restore: %s: %w", msg, ErrRestore)
	}
	return fmt.Errorf("stamper: restore: %s: %w: %w", msg, ErrRestore, inner)
}

// RestoreBatch rebuilds an empty batch's reservation log from its snapshot
// chain, applies the margin as a persisted floor, and publishes a restore
// marker AFTER the database commit.
//
// The ordering is: PutSegment(marker) (the marker is unreachable until it is
// published), then the write transaction (rows + floor + snapshot_seq/ref =
// markerRef), then PublishHead(markerRef). Publishing last means two Services
// can no longer leave the head pointing at a marker the database lost. If the
// publish fails after a successful commit, RestoreBatch returns the
// RestoreResult together with ErrRestoreHeadStale (which also wraps
// ErrRestore): the database is restored and consistent, and the head is stale
// until the next SnapshotBatch, whose segment chains on the committed
// snapshot_ref and so heals the head. It refuses any batch that is not empty.
//
// Locking follows Reserve and the Snapshotter: the per-batch snapshot lock,
// then the per-batch state mutex, then (only around the transaction) the
// WriteGate. No sink call happens while the WriteGate is held.
func (s *Service) RestoreBatch(ctx context.Context, sink SegmentSink, batchID [32]byte, opts RestoreOptions) (RestoreResult, error) {
	margin := opts.Margin
	if margin == 0 {
		margin = DefaultRestoreMargin
	}
	maxEntries := opts.MaxEntries
	if maxEntries == 0 {
		maxEntries = DefaultRestoreMaxEntries
	}
	if err := ctx.Err(); err != nil {
		return RestoreResult{}, restoreError(err, "context")
	}

	sb := s.snapshotBatchFor(batchID)
	sb.mu.Lock()
	defer sb.mu.Unlock()

	st := s.acquire(batchID, s.now())
	defer st.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			st.reset()
			panic(r)
		}
	}()

	batch, snapSeq, snapRef, err := s.readBatchForRestore(ctx, batchID)
	if err != nil {
		st.reset()
		return RestoreResult{}, err
	}

	// Advisory, lock-protected pre-check: refuse before touching the sink.
	if snapSeq != 0 || snapRef != nil {
		st.reset()
		return RestoreResult{}, restoreError(ErrSnapshotState, "batch snapshot state is not empty (seq %d)", snapSeq)
	}
	items, floors, err := s.countRestoreResidue(ctx, batchID)
	if err != nil {
		st.reset()
		return RestoreResult{}, err
	}
	if items != 0 || floors != 0 {
		st.reset()
		return RestoreResult{}, restoreError(nil, "batch is not empty (%d items, %d floors)", items, floors)
	}

	head, ok, err := sink.ReadHead(ctx, batchID)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "read head")
	}
	if !ok {
		st.reset()
		return RestoreResult{}, restoreError(nil, "no snapshot head")
	}

	segs, err := WalkChain(ctx, sink, batchID, head, opts.MaxSegments, maxEntries)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "walk chain")
	}
	root := segs[0].Root
	if root == nil || root.Depth != batch.Depth || root.BucketDepth != batch.BucketDepth || root.Immutable != batch.Immutable {
		st.reset()
		return RestoreResult{}, restoreError(nil, "root parameters do not match the batch row")
	}

	res, err := ReplayChain(segs, batch.BucketDepth, batch.Depth)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "replay chain")
	}
	if res.LastSeq == 0 {
		st.reset()
		return RestoreResult{}, restoreError(nil, "snapshot chain holds no entries")
	}

	// The floor is the restored counters plus the margin, computed directly
	// from the one replay rather than replaying the chain a second time with
	// the marker appended. addSaturating clamps at MaxUint32, exactly as the
	// marker replay would (TestRestoreFloorMatchesMarkerReplay pins the
	// equality).
	floorCounts := make([]uint32, len(res.Counts))
	for b, c := range res.Counts {
		floorCounts[b] = addSaturating(c, uint32(margin))
	}
	floor := floorsBlobLE(floorCounts)

	var prev [32]byte
	copy(prev[:], head.Bytes())
	marker := Segment{
		Previous: prev,
		FirstSeq: res.LastSeq + 1,
		Restore:  true,
		Advance:  margin,
		BatchID:  batchID,
	}
	data, err := EncodeSegment(marker)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "encode marker")
	}
	// Put the marker first so it is durable on the sink before the commit, but
	// leave it unpublished: it is unreachable from the head until PublishHead.
	markerRef, err := sink.PutSegment(ctx, batchID, data)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "put marker")
	}

	var writeErr error
	func() {
		// Released by this defer even if writeTx panics, so the gate cannot leak.
		if g := s.writeGate; g != nil {
			g.Lock()
			defer g.Unlock()
		}
		writeErr = s.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
			return nil, s.applyRestore(ctx, c, batchID, res.Rows, floor, markerRef, res.LastSeq)
		})
	}()
	if writeErr != nil {
		st.reset()
		// An ambiguous commit error (the commit may have become durable before
		// the error surfaced) is resolved by reading the state back: if the
		// batch now points at OUR marker, the restore committed and only the
		// head publish remains.
		if !s.restoreCommitted(batchID, markerRef) {
			return RestoreResult{}, restoreError(writeErr, "commit restore")
		}
	}

	// The rows are durable: the next Reserve reloads the rebuilt rows and floor.
	st.reset()

	// The restore used this sink, so it is the canonical one: guard later wipes
	// against it unless a head reader is already set. Done after the commit so
	// the guard's behaviour for a Reserve racing the restore is unchanged.
	if hr, ok := sink.(HeadReader); ok {
		s.adoptHeadReader(hr)
	}

	var headOut [32]byte
	copy(headOut[:], markerRef.Bytes())
	result := RestoreResult{Rows: len(res.Rows), LastSeq: res.LastSeq, Margin: margin, Head: headOut}

	if err := sink.PublishHead(ctx, batchID, markerRef); err != nil {
		// The database is restored and consistent; only the head is stale. A
		// later SnapshotBatch chains on snapshot_ref (the marker), so the head
		// heals without a second restore.
		return result, restoreError(errors.Join(ErrRestoreHeadStale, err), "publish marker after commit")
	}
	return result, nil
}

// restoreCommitted reports whether the batch row already points at markerRef.
// It uses a fresh context: the caller's may be the reason the commit errored.
func (s *Service) restoreCommitted(batchID [32]byte, markerRef swarm.Address) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ref []byte
	if err := s.db.QueryRowContext(ctx,
		`select snapshot_ref from stamp_batches where batch_id = ?`, batchID[:]).Scan(&ref); err != nil {
		return false
	}
	return len(ref) == 32 && swarm.NewAddress(ref).Equal(markerRef)
}

// readBatchForRestore reads the frozen batch parameters and the snapshot cursor.
func (s *Service) readBatchForRestore(ctx context.Context, batchID [32]byte) (Batch, uint64, *[32]byte, error) {
	var depth, bucketDepth, immutable, snapSeq int64
	var ref []byte
	var refType string
	err := s.db.QueryRowContext(ctx,
		`select depth, bucket_depth, immutable, snapshot_seq, snapshot_ref, typeof(snapshot_ref) from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&depth, &bucketDepth, &immutable, &snapSeq, &ref, &refType)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, 0, nil, restoreError(ErrBatchUnknown, "batch not found")
	}
	if err != nil {
		return Batch{}, 0, nil, restoreError(err, "read batch row")
	}
	if immutable != 1 {
		return Batch{}, 0, nil, restoreError(ErrSnapshotState, "immutable flag is %d", immutable)
	}
	if snapSeq < 0 {
		return Batch{}, 0, nil, restoreError(ErrSnapshotState, "negative snapshot_seq %d", snapSeq)
	}
	var refPtr *[32]byte
	switch refType {
	case "null":
		if snapSeq != 0 {
			return Batch{}, 0, nil, restoreError(ErrSnapshotState, "snapshot_ref null with snapshot_seq %d", snapSeq)
		}
	case "blob":
		if len(ref) != 32 {
			return Batch{}, 0, nil, restoreError(ErrSnapshotState, "snapshot_ref length %d", len(ref))
		}
		var r [32]byte
		copy(r[:], ref)
		refPtr = &r
	default:
		return Batch{}, 0, nil, restoreError(ErrSnapshotState, "snapshot_ref type %s", refType)
	}
	b := Batch{ID: batchID, Depth: uint8(depth), BucketDepth: uint8(bucketDepth), Immutable: true}
	return b, uint64(snapSeq), refPtr, nil
}

// countRestoreResidue counts the rows a restore would overwrite.
func (s *Service) countRestoreResidue(ctx context.Context, batchID [32]byte) (int64, int64, error) {
	var items, floors int64
	if err := s.db.QueryRowContext(ctx,
		`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&items); err != nil {
		return 0, 0, restoreError(err, "count stamp_items")
	}
	if err := s.db.QueryRowContext(ctx,
		`select count(*) from stamp_floors where batch_id = ?`, batchID[:]).Scan(&floors); err != nil {
		return 0, 0, restoreError(err, "count stamp_floors")
	}
	return items, floors, nil
}

// applyRestore runs inside the write transaction: it re-checks emptiness
// authoritatively, inserts the rebuilt rows and one floor, and advances the
// snapshot cursor.
func (s *Service) applyRestore(ctx context.Context, c *sql.Conn, batchID [32]byte, rows []ReplayRow, floor []byte, markerRef swarm.Address, lastSeq uint64) error {
	var items, floorRows, snapSeq int64
	var ref []byte
	var refType string
	if err := c.QueryRowContext(ctx, `select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&items); err != nil {
		return err
	}
	if err := c.QueryRowContext(ctx, `select count(*) from stamp_floors where batch_id = ?`, batchID[:]).Scan(&floorRows); err != nil {
		return err
	}
	if err := c.QueryRowContext(ctx,
		`select snapshot_seq, snapshot_ref, typeof(snapshot_ref) from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&snapSeq, &ref, &refType); err != nil {
		return err
	}
	if items != 0 || floorRows != 0 || snapSeq != 0 || refType != "null" {
		return fmt.Errorf("stamper: restore: batch not empty at commit (%d items, %d floors, seq %d): %w", items, floorRows, snapSeq, ErrSnapshotState)
	}

	for start := 0; start < len(rows); start += restoreInsertChunk {
		end := start + restoreInsertChunk
		if end > len(rows) {
			end = len(rows)
		}
		n := end - start
		var query strings.Builder
		query.WriteString(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values `)
		args := make([]any, 0, n*restoreInsertColumns)
		for i := start; i < end; i++ {
			if i > start {
				query.WriteByte(',')
			}
			query.WriteString("(?, ?, ?, ?, ?, ?)")
			r := rows[i]
			args = append(args, batchID[:], int64(r.Seq), r.ID[:], r.Addr[:], int64(r.Bucket), int64(r.Idx))
		}
		if _, err := c.ExecContext(ctx, query.String(), args...); err != nil {
			return err
		}
	}

	var maxEpoch int64
	if err := c.QueryRowContext(ctx,
		`select coalesce(max(epoch), 0) from stamp_floors where batch_id = ?`, batchID[:]).Scan(&maxEpoch); err != nil {
		return err
	}
	if _, err := c.ExecContext(ctx,
		`insert into stamp_floors (batch_id, epoch, floors) values (?, ?, ?)`, batchID[:], maxEpoch+1, floor); err != nil {
		return err
	}

	res, err := c.ExecContext(ctx,
		`update stamp_batches set snapshot_seq = ?, snapshot_ref = ? where batch_id = ?`,
		int64(lastSeq), markerRef.Bytes(), batchID[:])
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("stamper: restore: batch row not updated")
	}
	return nil
}

// floorsBlobLE encodes per-bucket counters as little-endian uint32, the
// stamp_floors layout.
func floorsBlobLE(counts []uint32) []byte {
	out := make([]byte, 4*len(counts))
	for i, v := range counts {
		binary.LittleEndian.PutUint32(out[i*4:], v)
	}
	return out
}
