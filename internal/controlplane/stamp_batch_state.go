package controlplane

import (
	"context"
	"errors"
	"fmt"
)

// StampBatchState is the narrow, data-free local reservation view of one stamp
// batch that startup recovery and the snapshot loop need. It carries no
// ownership, snapshot cursor bytes, or registry identity: only the counts and
// the snapshot_seq/has-ref shape a caller acts on.
type StampBatchState struct {
	ID             [32]byte
	ItemCount      int64
	FloorCount     int64
	SnapshotSeq    uint64
	HasSnapshotRef bool
}

// Pristine reports whether the local reservation log is empty and unborn: no
// items, no floors, snapshot_seq zero and no snapshot_ref. A pristine batch is
// the only local state a restore rebuilds from the authenticated sink head; a
// pristine batch with no head is simply new.
func (s StampBatchState) Pristine() bool {
	return s.ItemCount == 0 && s.FloorCount == 0 && s.SnapshotSeq == 0 && !s.HasSnapshotRef
}

// Data-free failure classes for the stamp-batch state reader. None of them ever
// carries a batch id, a reference, or SQL text.
var (
	errStampBatchList  = errors.New("stamp batch list failed")
	errStampBatchState = errors.New("stamp batch state failed")
	// errStampBatchIDLen is the fail-closed class for a stored batch id that is
	// not exactly 32 bytes.
	errStampBatchIDLen = errors.New("stamp batch id is not 32 bytes")
)

// ListStampBatchIDs returns every stamp batch's 32-byte id in ascending id
// order. It is the ONE deterministic worklist the snapshot loop drives. A
// stored id that is not 32 bytes fails the whole list closed.
func (s *Store) ListStampBatchIDs(ctx context.Context) ([][32]byte, error) {
	if s == nil || s.DB == nil {
		return nil, errStampBatchList
	}
	rows, err := s.DB.QueryContext(ctx, `select batch_id from stamp_batches order by batch_id`)
	if err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	defer rows.Close()
	var out [][32]byte
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, stampBatchListError(ctx, err)
		}
		id, err := stampBatchID(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	return out, nil
}

// ListStampBatchStates returns the local reservation state of every stamp batch
// in ascending id order. It is read once at startup to decide restore vs
// force-snapshot per batch. As with ListStampBatchIDs, a stored id that is not
// 32 bytes fails the whole list closed.
func (s *Store) ListStampBatchStates(ctx context.Context) ([]StampBatchState, error) {
	if s == nil || s.DB == nil {
		return nil, errStampBatchState
	}
	rows, err := s.DB.QueryContext(ctx,
		`select b.batch_id, b.snapshot_seq, typeof(b.snapshot_ref),
			(select count(*) from stamp_items i where i.batch_id = b.batch_id),
			(select count(*) from stamp_floors f where f.batch_id = b.batch_id)
		from stamp_batches b order by b.batch_id`)
	if err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	defer rows.Close()
	var out []StampBatchState
	for rows.Next() {
		var blob []byte
		var refType string
		var seq int64
		var items, floors int64
		if err := rows.Scan(&blob, &seq, &refType, &items, &floors); err != nil {
			return nil, stampBatchListError(ctx, err)
		}
		id, err := stampBatchID(blob)
		if err != nil {
			return nil, err
		}
		if seq < 0 {
			return nil, errStampBatchState
		}
		out = append(out, StampBatchState{
			ID:             id,
			ItemCount:      items,
			FloorCount:     floors,
			SnapshotSeq:    uint64(seq),
			HasSnapshotRef: refType != "null",
		})
	}
	if err := rows.Err(); err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	return out, nil
}

// stampBatchID validates that a stored batch id is exactly 32 bytes. It never
// echoes the value.
func stampBatchID(raw []byte) ([32]byte, error) {
	if len(raw) != 32 {
		return [32]byte{}, errStampBatchIDLen
	}
	var id [32]byte
	copy(id[:], raw)
	return id, nil
}

// stampBatchListError maps a list failure to a data-free error, preserving
// context cancellation/deadline via errors.Is.
func stampBatchListError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", errStampBatchList, ctxErr)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", errStampBatchList, err)
	}
	return errStampBatchList
}
