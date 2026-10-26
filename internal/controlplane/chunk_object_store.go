package controlplane

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// ChunkObjectStore is the control-plane writable/readable ObjectStore over the
// chunk network (Docstore Files), with no Bee node HTTP API. Documents are
// split into stamped chunks through the registry's own stamper service, and read
// back through the chunk store.
//
// Writes select the batch's owning registry from the durable stamp_batches
// table (the exact postage batch a caller hands in), then build a per-call
// chunkstore.WindowedPutter that stamps every chunk in process with the
// registry key. A malformed or unknown batch id is a data-free,
// pre-side-effect failure: ZERO chunks are handed to the store, so callers may
// safely release a claim exactly as for the legacy uploader.
//
// Every error crossing this boundary is data-free (no URLs, refs, or batch
// ids), while preserving the classifications callers act on:
// resolve.ErrDocumentNotFound and resolve.ErrUploaderPreSideEffect through
// errors.Is, plus context cancellation and deadline.
type ChunkObjectStore struct {
	files  *docstore.Files
	store  *Store
	chunks chunkstore.Store
	stamps *stamper.Service
}

var (
	_ ObjectStore           = (*ChunkObjectStore)(nil)
	_ resolve.BoundedReader = (*ChunkObjectStore)(nil)
	// docstore.Files is the resolve.Reader the data plane and control plane
	// share; docstore.FeedReader is the FeedResolver the reconciler verifies
	// through.
	_ resolve.Reader = (*docstore.Files)(nil)
	_ FeedResolver   = (*docstore.FeedReader)(nil)
)

// NewChunkObjectStore builds the ObjectStore over a chunk source and an
// in-process stamper Service. The Files getter is chunks; the per-batch putter
// is resolved lazily on every Put from the caller's batch id.
//
// A nil (or typed-nil) dependency does not panic at construction: every
// operation then fails closed with a data-free error before any chunk work,
// because a nil sink would otherwise panic inside the putter's worker.
func NewChunkObjectStore(store *Store, chunks chunkstore.Store, stamps *stamper.Service) *ChunkObjectStore {
	o := &ChunkObjectStore{store: store, chunks: chunks, stamps: stamps}
	o.files = &docstore.Files{
		Getter:    chunks,
		NewPutter: o.newPutter,
	}
	return o
}

// newPutter builds the BatchPutter for one postage batch. It validates the
// batch id BEFORE any work, resolves the batch's owning registry from the
// durable stamp_batches row, and returns a WindowedPutter that stamps with that
// registry's key. Any failure here is pre-side-effect: the caller wraps it and
// no chunk is stored.
func (o *ChunkObjectStore) newPutter(ctx context.Context, batchID string) (docstore.BatchPutter, error) {
	return o.newPutterFor(ctx, 0, false, batchID)
}

// newPutterFor is newPutter with an optional acting-registry scope: when scoped
// is true the batch's owning registry MUST equal registryID, else the upload
// is refused before any work (a registry may never spend another registry's
// postage batch or have chunks stamped with another registry's key).
func (o *ChunkObjectStore) newPutterFor(ctx context.Context, registryID int64, scoped bool, batchID string) (docstore.BatchPutter, error) {
	batch, err := parseObjectBatchID(batchID)
	if err != nil {
		return nil, err
	}
	if isNilDependency(o.chunks) || o.stamps == nil || o.store == nil || o.store.DB == nil {
		return nil, fmt.Errorf("%w: chunk object store is not configured", resolve.ErrUploaderPreSideEffect)
	}
	var ownerID int64
	err = o.store.DB.QueryRowContext(ctx, `select registry_id from stamp_batches where batch_id = ?`, batch[:]).Scan(&ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: unknown postage batch", resolve.ErrUploaderPreSideEffect)
	}
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Keep the context class so callers can tell cancellation from a
			// broken lookup; still pre-side-effect (nothing was stored).
			return nil, fmt.Errorf("%w: %w: look up postage batch", resolve.ErrUploaderPreSideEffect, ctxErr)
		}
		return nil, fmt.Errorf("%w: look up postage batch", resolve.ErrUploaderPreSideEffect)
	}
	if scoped && ownerID != registryID {
		// Same message as an unknown batch: do not reveal that it exists.
		return nil, fmt.Errorf("%w: unknown postage batch", resolve.ErrUploaderPreSideEffect)
	}
	return chunkstore.NewWindowedPutter(o.chunks, LocalBatchStamper{
		Svc:        o.stamps,
		RegistryID: ownerID,
		BatchID:    batch,
	}, 0, 0), nil
}

// Put uploads data and returns its lowercase 64-hex root reference. See the
// type documentation for the failure classification.
func (o *ChunkObjectStore) Put(ctx context.Context, data []byte, batchID string) (string, error) {
	if o == nil || o.files == nil {
		return "", dataFreeObject("put", errors.New("chunk object store is not configured"))
	}
	ref, err := o.files.Put(ctx, data, batchID)
	if err != nil {
		return "", dataFreeObject("put", err)
	}
	return ref, nil
}

// PutStream and OpenObject expose the same bounded streaming capabilities the
// registry data plane uses, while retaining this control-plane graph's exact
// stamper, batch ownership, and chunk source.
func (o *ChunkObjectStore) PutStream(ctx context.Context, src io.Reader, size int64, batchID string) (string, error) {
	if o == nil || o.files == nil {
		return "", fmt.Errorf("%w: chunk object store is not configured", resolve.ErrUploaderPreSideEffect)
	}
	return o.files.PutStream(ctx, src, size, batchID)
}

func (o *ChunkObjectStore) Read(ctx context.Context, ref string) ([]byte, error) {
	if o == nil || o.files == nil {
		return nil, resolve.ErrDocumentNotFound
	}
	return o.files.Read(ctx, ref)
}

func (o *ChunkObjectStore) OpenObject(ctx context.Context, ref string, maxBytes int64) (io.ReadCloser, error) {
	if o == nil || o.files == nil {
		return nil, resolve.ErrDocumentNotFound
	}
	return o.files.OpenObject(ctx, ref, maxBytes)
}

// PutForRegistry is Put scoped to the acting registry: the batch must be owned
// by registryID (stamp_batches.registry_id), else the upload fails
// pre-side-effect with the same error as an unknown batch.
//
// The plain Put has NO acting-registry parameter (the ObjectStore contract), so
// it stamps with the OWNING registry of whatever batch id it is handed. Callers
// that act for a registry (the reconciler and publisher, wired in 3.5b2) MUST
// use PutForRegistry; plain Put is safe only where the batch id is trusted.
func (o *ChunkObjectStore) PutForRegistry(ctx context.Context, registryID int64, data []byte, batchID string) (string, error) {
	if o == nil || o.files == nil {
		return "", dataFreeObject("put", errors.New("chunk object store is not configured"))
	}
	scoped := &docstore.Files{
		Getter: o.chunks,
		NewPutter: func(ctx context.Context, batchID string) (docstore.BatchPutter, error) {
			return o.newPutterFor(ctx, registryID, true, batchID)
		},
	}
	if isNilDependency(o.chunks) {
		return "", dataFreeObject("put", fmt.Errorf("%w: chunk object store is not configured", resolve.ErrUploaderPreSideEffect))
	}
	ref, err := scoped.Put(ctx, data, batchID)
	if err != nil {
		return "", dataFreeObject("put", err)
	}
	return ref, nil
}

// Get reads the immutable object at ref (bounded by the Files default).
func (o *ChunkObjectStore) Get(ctx context.Context, ref string) ([]byte, error) {
	if o == nil || o.files == nil {
		return nil, dataFreeObject("get", errors.New("chunk object store is not configured"))
	}
	if isNilDependency(o.chunks) {
		return nil, dataFreeObject("get", errors.New("chunk object store is not configured"))
	}
	data, err := o.files.Get(ctx, ref)
	if err != nil {
		return nil, dataFreeObject("get", err)
	}
	return data, nil
}

// ReadBounded reads the object at ref only if its authenticated size is at most
// maxBytes. It is the resolve.BoundedReader contract so this store can also
// serve bounded verification reads.
func (o *ChunkObjectStore) ReadBounded(ctx context.Context, ref string, maxBytes int64) ([]byte, error) {
	if o == nil || o.files == nil {
		return nil, dataFreeObject("bounded read", errors.New("chunk object store is not configured"))
	}
	if isNilDependency(o.chunks) {
		return nil, dataFreeObject("bounded read", errors.New("chunk object store is not configured"))
	}
	data, err := o.files.ReadBounded(ctx, ref, maxBytes)
	if err != nil {
		return nil, dataFreeObject("bounded read", err)
	}
	return data, nil
}

// parseObjectBatchID validates a 64-hex postage batch id and returns its 32
// bytes. The error is data-free and pre-side-effect.
func parseObjectBatchID(s string) ([32]byte, error) {
	var out [32]byte
	if len(s) != 64 || !isHexString(s) {
		return out, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != 32 {
		return out, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	copy(out[:], raw)
	return out, nil
}

// objectStoreError carries a FIXED message plus the sentinel that classifies
// it. The wrapped raw error is dropped: Files, splitter and stamper errors can
// embed chunk addresses or other internal detail that must not cross the
// ObjectStore boundary.
type objectStoreError struct {
	msg  string
	kind error
}

func (e *objectStoreError) Error() string { return e.msg }
func (e *objectStoreError) Unwrap() error { return e.kind }

// dataFreeObject maps err to a data-free error that keeps only the classes
// ObjectStore callers act on: a conclusively-absent document, a pre-side-effect
// upload failure, and cancellation/deadline. The store-level dataFree in
// chunk_feed_updater.go is intentionally left for the feed-updater boundary,
// which classifies different sentinels.
func dataFreeObject(op string, err error) error {
	var kind error
	// Context classes win over the pre-side-effect class: a cancelled lookup
	// is both, and callers that branch on cancellation must see it.
	switch {
	case errors.Is(err, context.Canceled):
		kind = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		kind = context.DeadlineExceeded
	case errors.Is(err, resolve.ErrUploaderPreSideEffect):
		kind = resolve.ErrUploaderPreSideEffect
	case errors.Is(err, resolve.ErrDocumentNotFound):
		kind = resolve.ErrDocumentNotFound
	}
	return &objectStoreError{msg: "chunk object store: " + op + " failed", kind: kind}
}
