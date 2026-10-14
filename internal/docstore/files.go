package docstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync/atomic"

	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// defaultMaxDocumentBytes is the bound Read/Get apply when the Files'
// MaxDocumentBytes is zero.
const defaultMaxDocumentBytes = 8 << 20 // 8 MiB, the legacy BeeDocumentReadMaxBody

// ErrObjectTooLarge is the data-free outcome of a bounded read whose object's
// AUTHENTICATED size (the span of its content-addressed root chunk) exceeds the
// caller's bound. It is returned before any byte beyond the root chunk is read
// or allocated, so a bound can never be exceeded by an oversized or hostile
// object. It is never returned for a merely missing object.
var ErrObjectTooLarge = errors.New("docstore: object exceeds the configured bound")

// BatchPutter is the chunk sink of a Files write: it stores split chunks, then
// Flush makes the partial trailing window durable and Close releases the
// putter. *chunkstore.WindowedPutter satisfies it.
type BatchPutter interface {
	storage.Putter
	Flush(ctx context.Context) error
	Close() error
}

// Files reads and writes Swarm files (documents, blobs, manifests) as chunks
// over a chunkstore.Store, with no Bee node HTTP API. Writes go through
// chunkstore.Split into a per-batch BatchPutter; reads go through
// chunkstore.Join, bounded by an explicit upper limit so an object can never be
// read into unbounded memory and a truncated payload is never returned.
type Files struct {
	// Getter is the verifying chunk source (a chunkstore.Gateways in
	// production, chunkstore.Memory in tests). It must be non-nil for reads.
	Getter storage.Getter
	// NewPutter builds the BatchPutter for one batch. Stamping happens inside
	// the putter. batchID is the caller's postage batch; an empty batchID is
	// rejected before NewPutter is called.
	NewPutter func(ctx context.Context, batchID string) (BatchPutter, error)
	// MaxDocumentBytes bounds Read/Get; zero means defaultMaxDocumentBytes.
	MaxDocumentBytes int64
}

var _ resolve.Reader = (*Files)(nil)

// Put uploads data as a content-addressed file and returns its lowercase 64-hex
// root reference. It is PutStream over a bytes reader.
func (f *Files) Put(ctx context.Context, data []byte, batchID string) (string, error) {
	return f.PutStream(ctx, bytes.NewReader(data), int64(len(data)), batchID)
}

// PutStream uploads size bytes read from src and returns the lowercase 64-hex
// root reference. The reference is returned ONLY after the whole file was
// split and the putter was Flushed successfully.
//
// A failure BEFORE any chunk is handed to the putter — a nil src, a negative or
// MaxInt64 size, an empty batchID, a nil factory, or a factory error — wraps
// resolve.ErrUploaderPreSideEffect and writes nothing. A failure at or after
// the first chunk (a split error, a size mismatch, a Flush error) does NOT: the
// store may already hold orphaned chunks.
//
// The source is read through a reader limited to size+1 bytes and its actual
// byte count is compared to size AFTER the split. A source shorter or longer
// than size is an error and no reference is returned; the chunks the splitter
// already handed to the putter are ORPHANED (they are content-addressed and
// unreferenced, so they expire with the batch). The putter is always Closed,
// also on error and on context cancellation.
func (f *Files) PutStream(ctx context.Context, src io.Reader, size int64, batchID string) (string, error) {
	if src == nil {
		return "", fmt.Errorf("%w: stream source is nil", resolve.ErrUploaderPreSideEffect)
	}
	if size < 0 {
		return "", fmt.Errorf("%w: negative stream size", resolve.ErrUploaderPreSideEffect)
	}
	if size >= math.MaxInt64 {
		return "", fmt.Errorf("%w: stream size is too large", resolve.ErrUploaderPreSideEffect)
	}
	if batchID == "" {
		return "", fmt.Errorf("%w: empty postage batch id", resolve.ErrUploaderPreSideEffect)
	}
	if f.NewPutter == nil {
		return "", fmt.Errorf("%w: no putter factory configured", resolve.ErrUploaderPreSideEffect)
	}

	p, err := f.NewPutter(ctx, batchID)
	if err != nil {
		// Both classes stay visible: pre-side-effect AND the factory's own (e.g. a cancelled context).
		return "", fmt.Errorf("%w: new putter: %w", resolve.ErrUploaderPreSideEffect, err)
	}
	if p == nil {
		return "", fmt.Errorf("%w: putter factory returned nil", resolve.ErrUploaderPreSideEffect)
	}
	// The putter is released on every path, including validation of the read
	// byte count and a cancelled context.
	defer p.Close()

	counted := &countingReader{r: io.LimitReader(&ctxReader{ctx: ctx, r: src}, size+1)}
	root, err := splitCtx(ctx, p, counted)
	if err != nil {
		return "", fmt.Errorf("docstore: split object: %w", err)
	}
	// The read byte count is checked AFTER the split (the reference is never
	// returned for a mismatch); already-put chunks are orphaned.
	if counted.n != size {
		return "", fmt.Errorf("docstore: stream size mismatch: declared %d, read %d", size, counted.n)
	}
	if err := p.Flush(ctx); err != nil {
		return "", fmt.Errorf("docstore: flush object: %w", err)
	}
	return strings.ToLower(root.String()), nil
}

// Read returns the immutable object at ref, bounded by MaxDocumentBytes. It
// implements resolve.Reader.
func (f *Files) Read(ctx context.Context, ref string) ([]byte, error) {
	return f.ReadBounded(ctx, ref, f.readBound())
}

// Get is Read; it implements registry.ObjectStore.
func (f *Files) Get(ctx context.Context, ref string) ([]byte, error) {
	return f.Read(ctx, ref)
}

// ReadBounded returns the object at ref only if its authenticated size is at
// most maxBytes. A ref that is not exactly 64 hex characters, a negative or
// MaxInt64 bound, and an oversized or missing object are all data-free errors.
// The result is allocated at exactly size — never at the bound — and a missing
// chunk later in the tree is an error, never a truncated payload.
func (f *Files) ReadBounded(ctx context.Context, ref string, maxBytes int64) ([]byte, error) {
	root, err := parseObjectRef(ref)
	if err != nil {
		return nil, err
	}
	if err := validateBound(maxBytes); err != nil {
		return nil, err
	}
	if f == nil || f.Getter == nil {
		return nil, errors.New("docstore: files has no getter")
	}

	spanG := &rootSpanGetter{g: f.Getter, root: root}
	rc, size, err := chunkstore.Join(ctx, spanG, root, redundancy.NONE)
	if err != nil {
		return nil, wrapJoinOpenError(err)
	}
	if size < 0 || !spanG.plain() {
		_ = rc.Close()
		return nil, errInvalidSpan
	}
	if size > maxBytes {
		_ = rc.Close()
		return nil, objectTooLarge(size, maxBytes)
	}
	defer rc.Close()

	buf := make([]byte, size)
	if _, err := io.ReadFull(rc, buf); err != nil {
		return nil, wrapReadError(err)
	}
	return buf, nil
}

// OpenObject streams the object at ref, enforcing maxBytes DURING the read and
// never yielding a truncated payload: a short read or a missing chunk is an
// error, never EOF. The returned ReadCloser releases the underlying joiner.
// Validation and the up-front size check are the same as ReadBounded.
func (f *Files) OpenObject(ctx context.Context, ref string, maxBytes int64) (io.ReadCloser, error) {
	root, err := parseObjectRef(ref)
	if err != nil {
		return nil, err
	}
	if err := validateBound(maxBytes); err != nil {
		return nil, err
	}
	if f == nil || f.Getter == nil {
		return nil, errors.New("docstore: files has no getter")
	}

	spanG := &rootSpanGetter{g: f.Getter, root: root}
	rc, size, err := chunkstore.Join(ctx, spanG, root, redundancy.NONE)
	if err != nil {
		return nil, wrapJoinOpenError(err)
	}
	if size < 0 || !spanG.plain() {
		_ = rc.Close()
		return nil, errInvalidSpan
	}
	if size > maxBytes {
		_ = rc.Close()
		return nil, objectTooLarge(size, maxBytes)
	}
	return &boundedObjectReader{rc: rc, max: maxBytes}, nil
}

func (f *Files) readBound() int64 {
	if f.MaxDocumentBytes <= 0 {
		return defaultMaxDocumentBytes
	}
	return f.MaxDocumentBytes
}

// errInvalidSpan: the root chunk is correctly hashed but its span does not
// decode to a valid size (a hostile root can carry any 8 span bytes; Bee casts
// the uint64 span to int64 without validation).
var errInvalidSpan = errors.New("docstore: object root has an invalid span")

// rootSpanGetter records the top span byte of the root chunk as the joiner
// fetches it. Files only ever writes plain (non-erasure-coded) objects, so
// every legitimate root has a zero top span byte. A non-zero byte means a
// level-encoded span (a hostile or foreign root: Bee would read it as a valid,
// possibly empty, object with an unvalidated redundancy level) or a size of
// 2^56 or more; both are rejected. The byte is stored once and read after Join.
type rootSpanGetter struct {
	g    storage.Getter
	root swarm.Address
	top  atomic.Int32 // 0 = not seen, 1 = plain, 2 = not plain
}

func (r *rootSpanGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	ch, err := r.g.Get(ctx, a)
	if err == nil && a.Equal(r.root) && len(ch.Data()) >= swarm.SpanSize {
		if ch.Data()[swarm.SpanSize-1] == 0 {
			r.top.CompareAndSwap(0, 1)
		} else {
			r.top.Store(2)
		}
	}
	return ch, err
}

// plain reports whether the root was seen and has a zero top span byte.
func (r *rootSpanGetter) plain() bool { return r.top.Load() == 1 }

func objectTooLarge(size, maxBytes int64) error {
	return fmt.Errorf("docstore: object size %d exceeds bound %d: %w", size, maxBytes, ErrObjectTooLarge)
}

// parseObjectRef accepts exactly 64 hex characters (either case) and decodes
// them to the 32-byte content address. Any other input is rejected BEFORE any
// chunk is fetched.
func parseObjectRef(ref string) (swarm.Address, error) {
	if len(ref) != 2*swarm.HashSize {
		return swarm.ZeroAddress, errors.New("docstore: object reference must be 64 hex characters")
	}
	raw, err := hex.DecodeString(ref)
	if err != nil || len(raw) != swarm.HashSize {
		return swarm.ZeroAddress, errors.New("docstore: object reference must be 64 hex characters")
	}
	return swarm.NewAddress(raw), nil
}

func validateBound(maxBytes int64) error {
	if maxBytes < 0 {
		return errors.New("docstore: bounded read requires a non-negative bound")
	}
	if maxBytes >= math.MaxInt64 {
		return errors.New("docstore: bounded read bound is too large")
	}
	return nil
}

// wrapJoinOpenError classifies a Join failure. A missing ROOT chunk (the only
// chunk Join reads before returning) is the conclusively-absent document; every
// other failure — a cancelled context, a corrupted root, a transport error — is
// returned wrapped but is not a not-found.
func wrapJoinOpenError(err error) error {
	if errors.Is(err, storage.ErrNotFound) {
		return fmt.Errorf("docstore: object root not found: %w", resolve.ErrDocumentNotFound)
	}
	return fmt.Errorf("docstore: join object root: %w", err)
}

// wrapReadError wraps a read failure AFTER the root was located. A missing
// chunk deeper in the tree is deliberately NOT classified as
// resolve.ErrDocumentNotFound: the document's root existed, so the object is
// corruption, not absence.
func wrapReadError(err error) error {
	return fmt.Errorf("docstore: read object: %w", err)
}

// splitCtx runs Split and returns as soon as ctx is done, even when the source
// is blocked inside Read (Bee's pipeline only checks the context between
// reads). The abandoned Split goroutine ends when the source Read returns; the
// caller (PutStream) closes the putter, so nothing more is stored after the
// putter is closed. A source that never returns keeps that goroutine alive, so
// sources should honour cancellation themselves.
func splitCtx(ctx context.Context, p storage.Putter, r io.Reader) (swarm.Address, error) {
	type result struct {
		root swarm.Address
		err  error
	}
	done := make(chan result, 1)
	go func() {
		root, err := chunkstore.Split(ctx, p, r, redundancy.NONE)
		done <- result{root, err}
	}()
	select {
	case res := <-done:
		return res.root, res.err
	case <-ctx.Done():
		return swarm.ZeroAddress, ctx.Err()
	}
}

// countingReader counts the bytes a pipeline actually consumed.
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// ctxReader fails a read promptly once the context is done, so a cancelled
// write does not block on a source that would otherwise keep producing bytes.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// boundedObjectReader enforces maxBytes while streaming. It never returns more
// than maxBytes; after exactly maxBytes it probes the underlying reader once, so
// an over-long stream is an ERROR (ErrObjectTooLarge), not an EOF. Close
// releases the underlying join reader.
type boundedObjectReader struct {
	rc    io.ReadCloser
	max   int64
	read  int64
	limit bool
	err   error
}

var _ io.ReadCloser = (*boundedObjectReader)(nil)

func (b *boundedObjectReader) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if b.limit {
		var probe [1]byte
		n, err := b.rc.Read(probe[:])
		if n > 0 {
			b.err = objectTooLarge(b.read, b.max)
			return 0, b.err
		}
		return 0, err
	}
	remaining := b.max - b.read
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := b.rc.Read(p)
	b.read += int64(n)
	if b.read >= b.max {
		b.limit = true
	}
	return n, err
}

func (b *boundedObjectReader) Close() error {
	return b.rc.Close()
}
