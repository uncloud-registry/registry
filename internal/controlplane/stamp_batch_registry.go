package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// ErrUnknownStampBatch is the fixed, data-free class for a stamp batch this
// control plane does not know: there is no stamp_batches row for it. It never
// carries a batch id, SQL text, or any other data. A stamp_batches row whose
// owning registry cannot be read (a missing or broken registry row) is NOT this
// class: the batch IS known, so that is a lookup failure (errStampBatchLookup).
var ErrUnknownStampBatch = errors.New("stamp batch is not known")

// errStampBatchLookup is the fixed, data-free class for a stamp batch ownership
// lookup that failed for a reason other than a missing row (a broken database
// or store). It is deliberately distinct from ErrUnknownStampBatch so callers
// can tell "no such batch" from "the lookup could not run".
var errStampBatchLookup = errors.New("stamp batch owner lookup failed")

// FindRegistryByStampBatch resolves a 32-byte postage batch to the Registry that
// owns it, reading the immutable stamp_batches.registry_id and then the
// canonical registry row. There is no caller-supplied registry: ownership comes
// only from the durable table, so a caller can never select a foreign registry.
//
// An unknown batch is ErrUnknownStampBatch and any other lookup failure is the
// data-free errStampBatchLookup; neither ever leaks SQL text. Context
// cancellation and deadline remain discoverable through errors.Is.
func (s *Store) FindRegistryByStampBatch(ctx context.Context, batchID [32]byte) (Registry, error) {
	if s == nil || s.DB == nil {
		return Registry{}, errStampBatchLookup
	}
	var ownerID int64
	err := s.DB.QueryRowContext(ctx, `select registry_id from stamp_batches where batch_id = ?`, batchID[:]).Scan(&ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return Registry{}, ErrUnknownStampBatch
	}
	if err != nil {
		return Registry{}, stampBatchLookupError(ctx, err)
	}
	reg, err := s.FindRegistryByID(ctx, ownerID)
	if err != nil {
		return Registry{}, stampBatchLookupError(ctx, err)
	}
	return reg, nil
}

// stampBatchLookupError maps a lookup failure to a data-free error, preserving
// context cancellation/deadline via errors.Is.
func stampBatchLookupError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", errStampBatchLookup, ctxErr)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", errStampBatchLookup, err)
	}
	return errStampBatchLookup
}
