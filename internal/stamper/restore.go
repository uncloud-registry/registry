package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// DefaultRestoreMargin is the per-bucket advance a restore marker applies when
// RestoreOptions.Margin is zero. A restore replays the snapshot only; the
// unsnapshotted tail (lost reservations) is not replayed, so every bucket is
// advanced by the margin to keep the restored counters at or above the true
// pre-wipe counters for any tail no larger than the margin in one bucket. The
// margin is persisted as a stamp_floors row so it survives a restart.
const DefaultRestoreMargin uint16 = 3

// restoreInsertChunk bounds how many stamp_items rows one prepared statement
// inserts before it is closed and reopened.
const restoreInsertChunk = 5000

// ErrRestore is wrapped by every RestoreBatch failure.
var ErrRestore = errors.New("stamper: restore failed")

// RestoreOptions tunes one RestoreBatch. Margin 0 takes DefaultRestoreMargin.
// MaxSegments and MaxEntries bound the chain walk (0 takes their own default).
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
// marker BEFORE the database commit. It refuses any batch that is not empty.
//
// Locking follows Reserve and the Snapshotter: the per-batch snapshot lock,
// then the per-batch state mutex, then (only around the transaction) the
// WriteGate. No sink call happens while the WriteGate is held.
func (s *Service) RestoreBatch(ctx context.Context, sink SegmentSink, batchID [32]byte, opts RestoreOptions) (RestoreResult, error) {
	margin := opts.Margin
	if margin == 0 {
		margin = DefaultRestoreMargin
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

	segs, err := WalkChain(ctx, sink, batchID, head, opts.MaxSegments, opts.MaxEntries)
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
	markerRef, err := sink.PutSegment(ctx, batchID, data)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "put marker")
	}

	// Replaying the chain WITH the marker gives the floor: it is the restored
	// state by construction, so the two can never disagree.
	all := make([]Segment, 0, len(segs)+1)
	all = append(all, segs...)
	all = append(all, marker)
	res2, err := ReplayChain(all, batch.BucketDepth, batch.Depth)
	if err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "replay chain with marker")
	}
	if len(res2.Rows) != len(res.Rows) {
		st.reset()
		return RestoreResult{}, restoreError(nil, "replay with marker changed the row count")
	}
	for i := range res.Rows {
		if res.Rows[i] != res2.Rows[i] {
			st.reset()
			return RestoreResult{}, restoreError(nil, "replay with marker changed row %d", i)
		}
	}

	// Publish BEFORE the commit: a crash here leaves an empty batch that
	// restores again from the marker (with a larger margin), never a stamping
	// batch without a marker.
	if err := sink.PublishHead(ctx, batchID, markerRef); err != nil {
		st.reset()
		return RestoreResult{}, restoreError(err, "publish marker")
	}

	floor := floorsBlobLE(res2.Counts)

	if g := s.writeGate; g != nil {
		g.Lock()
	}
	writeErr := s.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
		return nil, s.applyRestore(ctx, c, batchID, res.Rows, floor, markerRef, res.LastSeq)
	})
	if g := s.writeGate; g != nil {
		g.Unlock()
	}
	if writeErr != nil {
		st.reset()
		return RestoreResult{}, restoreError(writeErr, "commit restore")
	}

	// The next Reserve reloads the rebuilt rows and floor.
	st.reset()

	var headOut [32]byte
	copy(headOut[:], markerRef.Bytes())
	return RestoreResult{Rows: len(res.Rows), LastSeq: res.LastSeq, Margin: margin, Head: headOut}, nil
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
		stmt, err := c.PrepareContext(ctx,
			`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return err
		}
		for _, r := range rows[start:end] {
			if _, err := stmt.ExecContext(ctx, batchID[:], int64(r.Seq), r.ID[:], r.Addr[:], int64(r.Bucket), int64(r.Idx)); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		if err := stmt.Close(); err != nil {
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
