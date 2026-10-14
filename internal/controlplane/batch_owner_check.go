package controlplane

import (
	"context"
	"errors"
)

// errBatchNotOwned is the data-free refusal returned when a postage batch is
// not owned by the acting registry (or is unknown). It never carries a batch
// id, URL, or any other data. Unknown and foreign batches give the SAME error,
// so a caller cannot probe which batches exist.
var errBatchNotOwned = errors.New("postage batch is not owned by the registry")

// registryScopedObjectStore is the optional ObjectStore extension that scopes
// an upload to the acting registry: the batch must be owned by registryID, and
// the chunk is stamped with that registry's key.
type registryScopedObjectStore interface {
	PutForRegistry(ctx context.Context, registryID int64, data []byte, batchID string) (string, error)
}

// putDocument uploads data for reg, preferring the registry-scoped
// PutForRegistry seam whenever the store implements it (the chunk-network
// ChunkObjectStore does). A legacy store without it (e.g. the Bee object store)
// falls back to plain Put with the registry's default batch id, so legacy
// behaviour is byte-for-byte unchanged.
func putDocument(ctx context.Context, store ObjectStore, reg Registry, data []byte) (string, error) {
	if scoped, ok := store.(registryScopedObjectStore); ok {
		return scoped.PutForRegistry(ctx, reg.ID, data, reg.DefaultStampBatchID)
	}
	return store.Put(ctx, data, reg.DefaultStampBatchID)
}

// StampBatchOwnerCheck builds the optional Service.BatchOwnerCheck hook over a
// store: it returns nil exactly when a stamp_batches row exists with the given
// batch id AND registry_id == registryID. An unknown batch, a foreign batch,
// a malformed batch id, and a misconfigured store all return the SAME data-free
// errBatchNotOwned.
func StampBatchOwnerCheck(store *Store) func(ctx context.Context, registryID int64, batchID string) error {
	return func(ctx context.Context, registryID int64, batchID string) error {
		if store == nil || store.DB == nil {
			return errBatchNotOwned
		}
		batch, err := parseObjectBatchID(batchID)
		if err != nil {
			return errBatchNotOwned
		}
		var ownerID int64
		err = store.DB.QueryRowContext(ctx, `select registry_id from stamp_batches where batch_id = ?`, batch[:]).Scan(&ownerID)
		if err != nil || ownerID != registryID {
			return errBatchNotOwned
		}
		return nil
	}
}
