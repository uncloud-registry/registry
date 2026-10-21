package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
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

// RegistryStampBatch is one durable batch row owned by a registry. It carries
// no chain balance or snapshot cursor: inventory code combines it with fresh
// chain and stamper reads.
type RegistryStampBatch struct {
	ID          [32]byte
	Depth       uint8
	BucketDepth uint8
	CreatedAt   time.Time
	ExpiresAt   *time.Time
}

// ListRegistryStampBatches returns one registry's batch rows in ascending id
// order. A stored id/depth that is not structurally valid fails the whole read
// closed with a data-free class.
func (s *Store) ListRegistryStampBatches(ctx context.Context, registryID int64) ([]RegistryStampBatch, error) {
	if s == nil || s.DB == nil || registryID <= 0 {
		return nil, errStampBatchList
	}
	rows, err := s.DB.QueryContext(ctx, `select batch_id, depth, bucket_depth, created_at, expires_at
		from stamp_batches where registry_id = ? order by batch_id`, registryID)
	if err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	defer rows.Close()
	var out []RegistryStampBatch
	for rows.Next() {
		var raw []byte
		var depth, bucket int
		var createdText string
		var expiresText any
		if err := rows.Scan(&raw, &depth, &bucket, &createdText, &expiresText); err != nil {
			return nil, stampBatchListError(ctx, err)
		}
		id, err := stampBatchID(raw)
		if err != nil {
			return nil, err
		}
		if depth < 17 || depth > 40 || bucket != 16 {
			return nil, errStampBatchState
		}
		created, err := time.Parse(time.RFC3339, createdText)
		if err != nil {
			return nil, errStampBatchState
		}
		var expires *time.Time
		if expiresText != nil {
			text, ok := expiresText.(string)
			if !ok {
				return nil, errStampBatchState
			}
			parsed, err := time.Parse(time.RFC3339, text)
			if err != nil {
				return nil, errStampBatchState
			}
			expires = &parsed
		}
		out = append(out, RegistryStampBatch{
			ID: id, Depth: uint8(depth), BucketDepth: uint8(bucket),
			CreatedAt: created, ExpiresAt: expires,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, stampBatchListError(ctx, err)
	}
	return out, nil
}

// FindRegistryStampBatch reads one registry-owned batch. found is false when
// the id is unknown or belongs to another registry; the two cases are
// deliberately indistinguishable.
func (s *Store) FindRegistryStampBatch(ctx context.Context, registryID int64, batchID [32]byte) (RegistryStampBatch, bool, error) {
	if s == nil || s.DB == nil || registryID <= 0 {
		return RegistryStampBatch{}, false, errStampBatchList
	}
	var raw []byte
	var depth, bucket int
	var createdText string
	var expiresText any
	err := s.DB.QueryRowContext(ctx, `select batch_id, depth, bucket_depth, created_at, expires_at
		from stamp_batches where registry_id = ? and batch_id = ?`, registryID, batchID[:]).
		Scan(&raw, &depth, &bucket, &createdText, &expiresText)
	if errors.Is(err, sql.ErrNoRows) {
		return RegistryStampBatch{}, false, nil
	}
	if err != nil {
		return RegistryStampBatch{}, false, stampBatchListError(ctx, err)
	}
	id, err := stampBatchID(raw)
	if err != nil {
		return RegistryStampBatch{}, false, err
	}
	if depth < 17 || depth > 40 || bucket != 16 {
		return RegistryStampBatch{}, false, errStampBatchState
	}
	created, err := time.Parse(time.RFC3339, createdText)
	if err != nil {
		return RegistryStampBatch{}, false, errStampBatchState
	}
	var expires *time.Time
	if expiresText != nil {
		text, ok := expiresText.(string)
		if !ok {
			return RegistryStampBatch{}, false, errStampBatchState
		}
		parsed, err := time.Parse(time.RFC3339, text)
		if err != nil {
			return RegistryStampBatch{}, false, errStampBatchState
		}
		expires = &parsed
	}
	return RegistryStampBatch{ID: id, Depth: uint8(depth), BucketDepth: uint8(bucket), CreatedAt: created, ExpiresAt: expires}, true, nil
}

// ExtendStampBatchExpiry moves one registry-owned batch's stored expiry forward
// to at least target. NULL -> value and value -> later are allowed; an existing
// later expiry is preserved because the schema trigger only permits forward
// movement. It returns ErrStorageNotFound when the batch is not this registry's.
func (s *Store) ExtendStampBatchExpiry(ctx context.Context, registryID int64, batchID [32]byte, target time.Time) error {
	if s == nil || s.DB == nil || registryID <= 0 || target.IsZero() {
		return errStampBatchList
	}
	target = target.UTC()
	result, err := s.DB.ExecContext(ctx, `update stamp_batches
		set expires_at = case when expires_at is null or expires_at < ? then ? else expires_at end
		where registry_id = ? and batch_id = ?`, target.Format(time.RFC3339), target.Format(time.RFC3339), registryID, batchID[:])
	if err != nil {
		return stampBatchListError(ctx, err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return errStampBatchState
	}
	if n == 0 {
		return ErrStorageNotFound
	}
	return nil
}

// InsertStampBatch records one confirmed chain batch for a registry. A replay of
// the same id with identical shape is idempotent; any conflicting row is
// refused. It is used by explicit repository creation, which buys a dedicated
// batch outside the registry lifecycle.
func (s *Store) InsertStampBatch(ctx context.Context, registryID int64, created *chainpkg.BatchCreated, now time.Time) error {
	if s == nil || s.DB == nil || registryID <= 0 || created == nil ||
		created.BatchID == ([32]byte{}) || created.Depth < 17 || created.Depth > 40 ||
		created.BucketDepth != chainpkg.BucketDepth || !created.Immutable || now.IsZero() {
		return errStampBatchState
	}
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		return ensureStampBatchRow(ctx, c, registryID, created, now)
	})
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
