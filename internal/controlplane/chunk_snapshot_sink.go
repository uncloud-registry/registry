package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
	registryswarm "github.com/uncloud-registry/registry/internal/swarm"
)

// snapshotDocumentStore is the registry-scoped object store the sink writes and
// reads through: PutForRegistry stamps an upload with the owning registry's key,
// ReadBounded reads an immutable object back under an explicit bound. The
// control-plane ChunkObjectStore satisfies it.
type snapshotDocumentStore interface {
	PutForRegistry(ctx context.Context, registryID int64, data []byte, batchID string) (string, error)
	ReadBounded(ctx context.Context, ref string, maxBytes int64) ([]byte, error)
}

// ChunkSnapshotSink is the production stamper.SegmentSink over the chunk
// network. It stores segments through the registry-scoped object store (stamped
// with the batch's owning registry key) and publishes the per-batch head through
// the shared bootstrap feed updater on the deterministic
// "registry::<batch hex>::snapshot" feed.
//
// Batch ownership comes ONLY from the durable stamp_batches.registry_id (see
// Store.FindRegistryByStampBatch); there is no caller-supplied registry, so a
// caller can never spend a foreign batch or select a foreign registry. The feed
// owner is that registry's feed-owner address, exactly as every other
// control-plane feed.
//
// All four methods fail closed on a nil or typed-nil dependency or invalid
// configuration (a negative MaxSegmentBytes), validate before any side effect,
// and return data-free errors: no batch id, reference,
// registry slug, gateway URL, or key material ever crosses this boundary. The
// classes callers act on (context cancellation/deadline, a missing segment,
// feed outcomes) are preserved through errors.Is.
type ChunkSnapshotSink struct {
	// Store resolves a batch to its owning registry from stamp_batches.
	Store *Store
	// Objects is the registry-scoped object store (uploads and bounded reads).
	Objects snapshotDocumentStore
	// Feeds publishes the deterministic snapshot feed through the shared
	// bootstrap updater (first publish vs advance is decided by the durable
	// feed_created record).
	Feeds RegistryFeedUpdater
	// Resolve reads the deterministic snapshot feed head back.
	Resolve FeedResolver
	// MaxSegmentBytes bounds a segment upload and a segment read. Zero selects
	// stamper.DefaultMaxSegmentBytes. A negative value is invalid configuration
	// and fails closed (it never selects the default).
	MaxSegmentBytes int64
}

var (
	_ stamper.SegmentSink = (*ChunkSnapshotSink)(nil)
	_ stamper.HeadReader  = (*ChunkSnapshotSink)(nil)
)

// errSnapshotSinkNotConfigured is the fixed, data-free error for a sink missing
// any dependency. It never names the missing field.
var errSnapshotSinkNotConfigured = errors.New("chunk snapshot sink is not configured")

// errSnapshotRead is the fixed, data-free class for a failed segment read that
// is not a conclusive absence or a context outcome.
var errSnapshotRead = errors.New("chunk snapshot sink: read segment failed")

// errSnapshotBadRef is the fixed, data-free class for a malformed,
// non-canonical, zero, or non-32-byte reference.
var errSnapshotBadRef = errors.New("chunk snapshot sink: invalid reference")

// errSnapshotSinkBadBound is the fixed, data-free class for invalid
// configuration: a negative MaxSegmentBytes. Only zero selects the default.
var errSnapshotSinkBadBound = errors.New("chunk snapshot sink: invalid segment bound")

// configured reports whether every dependency the sink needs is present and its
// configuration is valid. A nil or typed-nil dependency fails closed (no
// panic); a negative MaxSegmentBytes is invalid and also fails closed.
func (s *ChunkSnapshotSink) configured() error {
	if s == nil || s.Store == nil || s.Store.DB == nil ||
		isNilDependency(s.Objects) || isNilDependency(s.Feeds) || isNilDependency(s.Resolve) {
		return errSnapshotSinkNotConfigured
	}
	if s.MaxSegmentBytes < 0 {
		return errSnapshotSinkBadBound
	}
	return nil
}

// maxSegmentBytes is the effective per-segment bound. Zero selects the default;
// configured() has already rejected a negative bound.
func (s *ChunkSnapshotSink) maxSegmentBytes() int64 {
	if s.MaxSegmentBytes > 0 {
		return s.MaxSegmentBytes
	}
	return stamper.DefaultMaxSegmentBytes
}

// PutSegment enforces the effective byte cap BEFORE DecodeSegment, then decodes
// and validates the segment for batchID before any write, resolves the batch's
// owning registry from the durable table, uploads the segment through
// PutForRegistry with that registry's key, and returns the strict 32-byte Swarm
// reference. The cap runs first because DecodeSegment allocates from the
// declared entry count: a hostile oversized buffer is refused without decoding
// or allocating. A malformed, oversized, mismatched, unknown, or foreign
// segment has ZERO side effects.
func (s *ChunkSnapshotSink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	if err := s.configured(); err != nil {
		return swarm.ZeroAddress, err
	}
	if err := ctx.Err(); err != nil {
		return swarm.ZeroAddress, err
	}
	if int64(len(data)) > s.maxSegmentBytes() {
		return swarm.ZeroAddress, fmt.Errorf("%w: segment is %d bytes", stamper.ErrBadSegment, len(data))
	}
	seg, err := stamper.DecodeSegment(data, batchID)
	if err != nil {
		return swarm.ZeroAddress, err
	}
	if seg.BatchID != batchID {
		return swarm.ZeroAddress, fmt.Errorf("%w: embedded batch id mismatch", stamper.ErrBadSegment)
	}
	reg, err := s.Store.FindRegistryByStampBatch(ctx, batchID)
	if err != nil {
		return swarm.ZeroAddress, err
	}
	ref, err := s.Objects.PutForRegistry(ctx, reg.ID, data, hex.EncodeToString(batchID[:]))
	if err != nil {
		return swarm.ZeroAddress, snapshotDataFree("upload segment", err)
	}
	addr, err := parseSnapshotRef(ref)
	if err != nil {
		return swarm.ZeroAddress, err
	}
	return addr, nil
}

// PublishHead resolves the durable owner and publishes the deterministic
// snapshot feed through the shared bootstrap updater with createOnly=false, so
// the durable feed_created record decides first publish vs advance. A malformed
// or zero ref, and a not-configured or unknown-batch failure, have ZERO side
// effects.
func (s *ChunkSnapshotSink) PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error {
	if err := s.configured(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	addr, err := strictSnapshotRef(ref)
	if err != nil {
		return err
	}
	reg, err := s.Store.FindRegistryByStampBatch(ctx, batchID)
	if err != nil {
		return err
	}
	feed := spec.SnapshotFeedRef(reg.FeedOwnerAddress, batchID)
	if err := s.Feeds.UpdateRegistryFeed(ctx, reg, feed, hex.EncodeToString(addr[:]), hex.EncodeToString(batchID[:]), false); err != nil {
		return snapshotDataFree("publish head", err)
	}
	return nil
}

// ReadHead resolves the durable owner and the deterministic snapshot feed. An
// absent feed is (zero, false, nil); every other outcome is an error. A present
// head must be a canonical 64-hex/32-byte reference.
func (s *ChunkSnapshotSink) ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error) {
	if err := s.configured(); err != nil {
		return swarm.ZeroAddress, false, err
	}
	if err := ctx.Err(); err != nil {
		return swarm.ZeroAddress, false, err
	}
	reg, err := s.Store.FindRegistryByStampBatch(ctx, batchID)
	if err != nil {
		return swarm.ZeroAddress, false, err
	}
	feed := spec.SnapshotFeedRef(reg.FeedOwnerAddress, batchID)
	ref, err := s.Resolve.ResolveFeed(ctx, feed)
	if err != nil {
		if isConclusiveFeedAbsence(err) {
			return swarm.ZeroAddress, false, nil
		}
		return swarm.ZeroAddress, false, snapshotDataFree("resolve head", err)
	}
	addr, err := parseSnapshotRef(ref)
	if err != nil {
		return swarm.ZeroAddress, false, err
	}
	return addr, true, nil
}

// ReadSegment performs a bounded immutable read through the object store. A
// conclusive document-not-found is stamper.ErrSegmentNotFound; a context
// cancellation/deadline is preserved; an oversized object is refused rather
// than truncated. The input and output references are strict 32 bytes.
func (s *ChunkSnapshotSink) ReadSegment(ctx context.Context, ref swarm.Address) ([]byte, error) {
	if err := s.configured(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	addr, err := strictSnapshotRef(ref)
	if err != nil {
		return nil, err
	}
	data, err := s.Objects.ReadBounded(ctx, hex.EncodeToString(addr[:]), s.maxSegmentBytes())
	if err != nil {
		return nil, snapshotReadError(err)
	}
	return data, nil
}

// parseSnapshotRef decodes a canonical reference to its 32 bytes. Only exactly
// 64 LOWERCASE hex is accepted (the canonical form the object store and the
// feed reader emit); an all-zero reference is never a valid segment or head.
func parseSnapshotRef(ref string) (swarm.Address, error) {
	raw, err := hex.DecodeString(ref)
	if err != nil || len(raw) != 32 {
		return swarm.ZeroAddress, errSnapshotBadRef
	}
	// hex.DecodeString accepts mixed case; re-encoding and requiring an exact
	// match enforces the single canonical lowercase spelling.
	if hex.EncodeToString(raw) != ref {
		return swarm.ZeroAddress, errSnapshotBadRef
	}
	var addr [32]byte
	copy(addr[:], raw)
	if addr == ([32]byte{}) {
		return swarm.ZeroAddress, errSnapshotBadRef
	}
	return swarm.NewAddress(raw), nil
}

// strictSnapshotRef requires a non-zero, exactly-32-byte address.
func strictSnapshotRef(ref swarm.Address) ([32]byte, error) {
	var out [32]byte
	b := ref.Bytes()
	if len(b) != 32 {
		return out, errSnapshotBadRef
	}
	copy(out[:], b)
	if out == ([32]byte{}) {
		return out, errSnapshotBadRef
	}
	return out, nil
}

// snapshotReadError maps a bounded-read failure to a data-free error, keeping
// only the classes callers act on.
func snapshotReadError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%w: %w", errSnapshotRead, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", errSnapshotRead, context.DeadlineExceeded)
	case errors.Is(err, resolve.ErrDocumentNotFound):
		return fmt.Errorf("chunk snapshot sink: read segment: %w", stamper.ErrSegmentNotFound)
	default:
		return errSnapshotRead
	}
}

// isConclusiveFeedAbsence reports whether err is a CONCLUSIVE feed-not-found
// with no stronger context or dependency class alongside it. A feed resolver
// wraps resolve.ErrFeedNotFound for a definitively absent feed; only that
// class, alone, means "absent". A concurrent cancellation/deadline or any
// dependency sentinel makes the outcome ambiguous, so it must surface as an
// error rather than masquerade as an absent head.
func isConclusiveFeedAbsence(err error) bool {
	if !errors.Is(err, resolve.ErrFeedNotFound) {
		return false
	}
	for _, stronger := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		docstore.ErrOutcomeUnknown,
		docstore.ErrFeedConflict,
		registryswarm.ErrFeedAlreadyExists,
		resolve.ErrDocumentNotFound,
		resolve.ErrUploaderPreSideEffect,
	} {
		if errors.Is(err, stronger) {
			return false
		}
	}
	return true
}

// snapshotSinkError carries a FIXED message plus the sentinel that classifies
// it. The wrapped raw error is dropped: object store, feed updater and stamper
// errors can embed references, batch ids, gateway bodies or key material that
// must not cross this boundary.
type snapshotSinkError struct {
	msg  string
	kind error
}

func (e *snapshotSinkError) Error() string { return e.msg }
func (e *snapshotSinkError) Unwrap() error { return e.kind }

// snapshotDataFree maps err to a data-free error that keeps only the classes
// callers act on.
func snapshotDataFree(op string, err error) error {
	var kind error
	switch {
	case errors.Is(err, context.Canceled):
		kind = context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		kind = context.DeadlineExceeded
	case errors.Is(err, docstore.ErrOutcomeUnknown):
		kind = docstore.ErrOutcomeUnknown
	case errors.Is(err, docstore.ErrFeedConflict):
		kind = docstore.ErrFeedConflict
	case errors.Is(err, registryswarm.ErrFeedAlreadyExists):
		kind = registryswarm.ErrFeedAlreadyExists
	case errors.Is(err, resolve.ErrDocumentNotFound):
		kind = resolve.ErrDocumentNotFound
	case errors.Is(err, resolve.ErrUploaderPreSideEffect):
		kind = resolve.ErrUploaderPreSideEffect
	}
	return &snapshotSinkError{msg: "chunk snapshot sink: " + op + " failed", kind: kind}
}
