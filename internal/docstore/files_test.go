package docstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	mrand "math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/bmt"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/file/pipeline/builder"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// fixedTestStamp returns a non-nil dummy stamp: chunkstore.Memory rejects
// stamp-less chunks, but nothing on the read path interprets the stamp.
func fixedTestStamp() swarm.Stamp {
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
}

// testBatchPutter is a BatchPutter over chunkstore.Memory that stamps each
// chunk with a dummy stamp and counts Flush/Close calls.
type testBatchPutter struct {
	mem *chunkstore.Memory

	mu       sync.Mutex
	puts     int
	flushes  int
	closes   int
	flushErr error
}

func (p *testBatchPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	p.mu.Lock()
	p.puts++
	p.mu.Unlock()
	return p.mem.Put(ctx, ch.WithStamp(fixedTestStamp()))
}

func (p *testBatchPutter) Flush(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flushes++
	return p.flushErr
}

func (p *testBatchPutter) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closes++
	return nil
}

func (p *testBatchPutter) counts() (puts, flushes, closes int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.puts, p.flushes, p.closes
}

type testPutterFactory struct {
	mem      *chunkstore.Memory
	flushErr error

	mu       sync.Mutex
	newCalls int
	newErr   error
	created  []*testBatchPutter
}

func (f *testPutterFactory) new(context.Context, string) (BatchPutter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newCalls++
	if f.newErr != nil {
		return nil, f.newErr
	}
	p := &testBatchPutter{mem: f.mem, flushErr: f.flushErr}
	f.created = append(f.created, p)
	return p, nil
}

func (f *testPutterFactory) last(t *testing.T) *testBatchPutter {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.created) == 0 {
		t.Fatal("no putter was created")
	}
	return f.created[len(f.created)-1]
}

func (f *testPutterFactory) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.newCalls
}

func newTestFiles(mem *chunkstore.Memory) (*Files, *testPutterFactory) {
	factory := &testPutterFactory{mem: mem}
	return &Files{Getter: mem, NewPutter: factory.new}, factory
}

func seededData(n int, seed int64) []byte {
	b := make([]byte, n)
	_, _ = mrand.New(mrand.NewSource(seed)).Read(b)
	return b
}

func addrOf(t *testing.T, ref string) swarm.Address {
	t.Helper()
	raw, err := hex.DecodeString(ref)
	if err != nil || len(raw) != swarm.HashSize {
		t.Fatalf("ref %q is not a 64-hex address", ref)
	}
	return swarm.NewAddress(raw)
}

// countingGetter counts every Get and can exclude one address (the root) so a
// test can assert that no chunk beyond the root was fetched.
type countingGetter struct {
	g    storage.Getter
	skip swarm.Address

	mu sync.Mutex
	n  int
}

func (c *countingGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	c.mu.Lock()
	if !a.Equal(c.skip) {
		c.n++
	}
	c.mu.Unlock()
	return c.g.Get(ctx, a)
}

func (c *countingGetter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// hidingGetter answers storage.ErrNotFound for one hidden address and delegates
// everything else, modelling a chunk that was deleted from the store.
type hidingGetter struct {
	g      storage.Getter
	hidden swarm.Address
}

func (h hidingGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(h.hidden) {
		return nil, storage.ErrNotFound
	}
	return h.g.Get(ctx, a)
}

// panicGetter fails the test if a read ever fetches a chunk.
type panicGetter struct{}

func (panicGetter) Get(context.Context, swarm.Address) (swarm.Chunk, error) {
	panic("a chunk must not be fetched")
}

// firstLeafAddress walks the first-reference path from root to the first leaf
// data chunk (span within one chunk).
func firstLeafAddress(t *testing.T, g storage.Getter, root swarm.Address) swarm.Address {
	t.Helper()
	addr := root
	for {
		ch, err := g.Get(context.Background(), addr)
		if err != nil {
			t.Fatalf("descend %s: %v", addr, err)
		}
		_, sb := redundancy.DecodeSpan(ch.Data()[:swarm.SpanSize])
		if int64(bmt.LengthFromSpan(sb)) <= swarm.ChunkSize {
			return addr
		}
		payload := ch.Data()[swarm.SpanSize:]
		if len(payload) < swarm.HashSize {
			t.Fatalf("intermediate chunk %s payload too short", addr)
		}
		addr = swarm.NewAddress(append([]byte(nil), payload[:swarm.HashSize]...))
	}
}

// cancelReader hands out data and cancels the context after cancelAfter bytes,
// so the pipeline notices the cancellation mid-stream.
type cancelReader struct {
	data        []byte
	cancelAfter int
	off         int
	cancel      context.CancelFunc
}

func (r *cancelReader) Read(p []byte) (int, error) {
	if r.off >= r.cancelAfter {
		r.cancel()
		return 0, context.Canceled
	}
	end := r.off + len(p)
	if end > r.cancelAfter {
		end = r.cancelAfter
	}
	n := copy(p, r.data[r.off:end])
	r.off += n
	return n, nil
}

var roundTripSizes = []int{0, 1, 4095, 4096, 4097, 1 << 20, 600 << 10, 3 << 20}

func TestFilesPutReadRoundTrip(t *testing.T) {
	for _, size := range roundTripSizes {
		t.Run(fmt.Sprintf("%d", size), func(t *testing.T) {
			data := seededData(size, int64(size))
			mem := chunkstore.NewMemory()
			f, factory := newTestFiles(mem)

			ref, err := f.Put(context.Background(), data, "batch-a")
			if err != nil {
				t.Fatalf("put: %v", err)
			}
			if len(ref) != 64 || ref != strings.ToLower(ref) {
				t.Fatalf("ref = %q, want lowercase 64-hex", ref)
			}

			got, err := f.Read(context.Background(), ref)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d", len(got), len(data))
			}

			_, flushes, closes := factory.last(t).counts()
			if flushes != 1 {
				t.Fatalf("flushes = %d, want 1", flushes)
			}
			if closes != 1 {
				t.Fatalf("closes = %d, want 1", closes)
			}
		})
	}
}

func TestFilesPutStreamOpenObjectRoundTrip(t *testing.T) {
	for _, size := range roundTripSizes {
		t.Run(fmt.Sprintf("%d", size), func(t *testing.T) {
			data := seededData(size, int64(size)+1)
			mem := chunkstore.NewMemory()
			f, factory := newTestFiles(mem)

			ref, err := f.PutStream(context.Background(), bytes.NewReader(data), int64(size), "batch-a")
			if err != nil {
				t.Fatalf("put stream: %v", err)
			}

			// bound == size is accepted.
			rc, err := f.OpenObject(context.Background(), ref, int64(size))
			if err != nil {
				t.Fatalf("open object: %v", err)
			}
			got, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("read object: %v", err)
			}
			if err := rc.Close(); err != nil {
				t.Fatalf("close object: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("read %d bytes, want %d", len(got), len(data))
			}

			_, flushes, closes := factory.last(t).counts()
			if flushes != 1 || closes != 1 {
				t.Fatalf("flush/close = %d/%d, want 1/1", flushes, closes)
			}
		})
	}
}

// TestFilesRootMatchesBeeBuilder is the oracle: the reference Files returns is
// exactly the root Bee's own builder computes for the same bytes.
func TestFilesRootMatchesBeeBuilder(t *testing.T) {
	data := seededData(700<<10, 99)
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)

	got, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	oracleMem := chunkstore.NewMemory()
	want, err := chunkstore.Split(context.Background(),
		chunkstore.NewStampingPutter(oracleMem, dummyStamper{}),
		bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("oracle split: %v", err)
	}
	if got != want.String() {
		t.Fatalf("ref = %q, want %q", got, want.String())
	}
	if got != strings.ToLower(got) {
		t.Fatalf("ref = %q, want lowercase", got)
	}
}

func TestFilesReadBoundAtSize(t *testing.T) {
	for _, size := range []int{1, 4097, 1 << 20} {
		t.Run(fmt.Sprintf("%d", size), func(t *testing.T) {
			data := seededData(size, int64(size))
			mem := chunkstore.NewMemory()
			f, _ := newTestFiles(mem)
			ref, err := f.Put(context.Background(), data, "batch-a")
			if err != nil {
				t.Fatalf("put: %v", err)
			}
			got, err := f.ReadBounded(context.Background(), ref, int64(size))
			if err != nil {
				t.Fatalf("read at bound: %v", err)
			}
			if !bytes.Equal(got, data) {
				t.Fatal("bytes differ at bound == size")
			}
		})
	}
}

// TestFilesReadBoundRejectsBeforeFetch pins that an object larger than the bound
// fails with ErrObjectTooLarge and fetches nothing beyond the root chunk.
func TestFilesReadBoundRejectsBeforeFetch(t *testing.T) {
	const size = 1 << 20
	data := seededData(size, 7)
	mem := chunkstore.NewMemory()
	factory := &testPutterFactory{mem: mem}
	cg := &countingGetter{g: mem}
	f := &Files{Getter: cg, NewPutter: factory.new}

	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	cg.skip = addrOf(t, ref)

	got, err := f.ReadBounded(context.Background(), ref, int64(size)-1)
	if !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("err = %v, want ErrObjectTooLarge", err)
	}
	if got != nil {
		t.Fatalf("got %d bytes, want nil", len(got))
	}
	if n := cg.count(); n != 0 {
		t.Fatalf("fetched %d chunks beyond the root, want 0", n)
	}
}

// TestFilesOpenObjectBoundRejects pins that OpenObject enforces the bound on an
// honest oversized object (an authenticated span cannot lie).
func TestFilesOpenObjectBoundRejects(t *testing.T) {
	const size = 1 << 20
	data := seededData(size, 8)
	mem := chunkstore.NewMemory()
	factory := &testPutterFactory{mem: mem}
	cg := &countingGetter{g: mem}
	f := &Files{Getter: cg, NewPutter: factory.new}

	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	cg.skip = addrOf(t, ref)

	rc, err := f.OpenObject(context.Background(), ref, int64(size)-1)
	if err == nil {
		// If the bound is enforced during streaming instead of at open, the
		// stream must still fail closed on the read past the bound.
		_, err = io.ReadAll(rc)
		_ = rc.Close()
	}
	if !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("err = %v, want ErrObjectTooLarge", err)
	}
	if n := cg.count(); n != 0 {
		t.Fatalf("fetched %d chunks beyond the root, want 0", n)
	}
}

func TestFilesMissingLeafErrorsNotDocumentNotFound(t *testing.T) {
	const size = 1 << 20
	data := seededData(size, 11)
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	leaf := firstLeafAddress(t, mem, addrOf(t, ref))

	hiding := &Files{Getter: hidingGetter{g: mem, hidden: leaf}, NewPutter: f.NewPutter}

	got, err := hiding.Read(context.Background(), ref)
	if err == nil {
		t.Fatal("read of a missing leaf returned no error")
	}
	if got != nil {
		t.Fatalf("got %d bytes, want nil (no truncated payload)", len(got))
	}
	if errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("err = %v, must NOT be ErrDocumentNotFound", err)
	}
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("err = %v, want it to wrap storage.ErrNotFound", err)
	}

	rc, err := hiding.OpenObject(context.Background(), ref, int64(size))
	if err != nil {
		t.Fatalf("open object: %v", err)
	}
	_, rerr := io.ReadAll(rc)
	_ = rc.Close()
	if rerr == nil {
		t.Fatal("streaming a missing leaf returned no error")
	}
	if errors.Is(rerr, io.EOF) {
		t.Fatal("a missing chunk must be an error, not EOF")
	}
	if errors.Is(rerr, resolve.ErrDocumentNotFound) {
		t.Fatalf("stream err = %v, must NOT be ErrDocumentNotFound", rerr)
	}
}

func TestFilesMissingRootIsDocumentNotFound(t *testing.T) {
	const size = 1 << 20
	data := seededData(size, 12)
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	root := addrOf(t, ref)

	hiding := &Files{Getter: hidingGetter{g: mem, hidden: root}, NewPutter: f.NewPutter}
	if _, err := hiding.Read(context.Background(), ref); !errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("err = %v, want ErrDocumentNotFound", err)
	}
	if _, err := hiding.OpenObject(context.Background(), ref, int64(size)); !errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("open err = %v, want ErrDocumentNotFound", err)
	}
}

func TestFilesPutStreamSizeMismatch(t *testing.T) {
	cases := []struct {
		name     string
		declared int64
		data     []byte
	}{
		{"short", 200, seededData(100, 1)},
		{"long", 100, seededData(200, 2)},
		{"short-by-one", 5000, seededData(4999, 3)},
		{"long-by-one", 5000, seededData(5001, 4)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := chunkstore.NewMemory()
			f, factory := newTestFiles(mem)
			ref, err := f.PutStream(context.Background(), bytes.NewReader(tc.data), tc.declared, "batch-a")
			if err == nil {
				t.Fatalf("PutStream returned ref %q for a size mismatch", ref)
			}
			if ref != "" {
				t.Fatalf("ref = %q, want empty", ref)
			}
			// The chunks may already have been handed to the putter, so the
			// error must NOT claim a pre-side-effect failure.
			if errors.Is(err, resolve.ErrUploaderPreSideEffect) {
				t.Fatal("a post-split failure must not be classified pre-side-effect")
			}
			_, _, closes := factory.last(t).counts()
			if closes != 1 {
				t.Fatalf("closes = %d, want 1", closes)
			}
		})
	}
}

func TestFilesCancelMidStream(t *testing.T) {
	const size = 3 << 20
	data := seededData(size, 21)
	mem := chunkstore.NewMemory()
	f, factory := newTestFiles(mem)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := &cancelReader{data: data, cancelAfter: 3 * swarm.ChunkSize, cancel: cancel}

	ref, err := f.PutStream(ctx, src, int64(size), "batch-a")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if ref != "" {
		t.Fatalf("ref = %q, want empty", ref)
	}
	_, _, closes := factory.last(t).counts()
	if closes != 1 {
		t.Fatalf("closes = %d, want 1", closes)
	}
}

func TestFilesPreSideEffectFailures(t *testing.T) {
	t.Run("empty batch id", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		f, factory := newTestFiles(mem)
		ref, err := f.Put(context.Background(), []byte("hello"), "")
		if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
		}
		if ref != "" {
			t.Fatalf("ref = %q, want empty", ref)
		}
		if factory.calls() != 0 {
			t.Fatal("the putter factory must not be called")
		}
		if mem.Len() != 0 {
			t.Fatal("nothing may be written")
		}
	})

	t.Run("nil factory", func(t *testing.T) {
		f := &Files{Getter: chunkstore.NewMemory()}
		if _, err := f.Put(context.Background(), []byte("hello"), "batch-a"); !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
		}
	})

	t.Run("factory error", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		factory := &testPutterFactory{mem: mem, newErr: errors.New("no stamper")}
		f := &Files{Getter: mem, NewPutter: factory.new}
		ref, err := f.Put(context.Background(), []byte("hello"), "batch-a")
		if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
		}
		if ref != "" {
			t.Fatalf("ref = %q, want empty", ref)
		}
		if mem.Len() != 0 {
			t.Fatal("nothing may be written")
		}
	})

	t.Run("nil source", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		f, factory := newTestFiles(mem)
		if _, err := f.PutStream(context.Background(), nil, 5, "batch-a"); !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
		}
		if factory.calls() != 0 {
			t.Fatal("the putter factory must not be called")
		}
	})

	t.Run("negative size", func(t *testing.T) {
		mem := chunkstore.NewMemory()
		f, factory := newTestFiles(mem)
		if _, err := f.PutStream(context.Background(), bytes.NewReader(nil), -1, "batch-a"); !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
			t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
		}
		if factory.calls() != 0 {
			t.Fatal("the putter factory must not be called")
		}
	})
}

func TestFilesFlushFailure(t *testing.T) {
	data := seededData(5000, 31)
	mem := chunkstore.NewMemory()
	factory := &testPutterFactory{mem: mem, flushErr: errors.New("stamp rejected")}
	f := &Files{Getter: mem, NewPutter: factory.new}

	ref, err := f.Put(context.Background(), data, "batch-a")
	if err == nil {
		t.Fatalf("Put returned ref %q despite a flush failure", ref)
	}
	if ref != "" {
		t.Fatalf("ref = %q, want empty", ref)
	}
	_, _, closes := factory.last(t).counts()
	if closes != 1 {
		t.Fatalf("closes = %d, want 1", closes)
	}
}

func TestFilesRefValidation(t *testing.T) {
	bad := []string{
		"",
		strings.Repeat("a", 63),
		strings.Repeat("a", 65),
		strings.Repeat("g", 64),
		strings.Repeat("z", 64),
		"0x" + strings.Repeat("a", 62),
		"not-a-reference",
	}
	for _, ref := range bad {
		f := &Files{Getter: panicGetter{}}
		if _, err := f.ReadBounded(context.Background(), ref, 1<<20); err == nil {
			t.Fatalf("ReadBounded accepted ref %q", ref)
		}
		if _, err := f.OpenObject(context.Background(), ref, 1<<20); err == nil {
			t.Fatalf("OpenObject accepted ref %q", ref)
		}
		if _, err := f.Read(context.Background(), ref); err == nil {
			t.Fatalf("Read accepted ref %q", ref)
		}
	}
}

// TestFilesUpperCaseRef pins that a genuine reference is accepted in either
// case (it decodes to the same bytes).
func TestFilesUpperCaseRef(t *testing.T) {
	data := seededData(5000, 41)
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	got, err := f.Read(context.Background(), strings.ToUpper(ref))
	if err != nil {
		t.Fatalf("read upper: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("upper-case ref read differs")
	}
}

func TestFilesMaxBytesValidation(t *testing.T) {
	f := &Files{Getter: panicGetter{}}
	valid := strings.Repeat("a", 64)
	for _, max := range []int64{-1, math.MaxInt64} {
		if _, err := f.ReadBounded(context.Background(), valid, max); err == nil {
			t.Fatalf("ReadBounded accepted maxBytes %d", max)
		}
		if _, err := f.OpenObject(context.Background(), valid, max); err == nil {
			t.Fatalf("OpenObject accepted maxBytes %d", max)
		}
	}
}

func TestFilesConcurrentReads(t *testing.T) {
	const size = 1 << 20
	data := seededData(size, 51)
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	ref, err := f.Put(context.Background(), data, "batch-a")
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	const readers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, readers)
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := f.Read(context.Background(), ref)
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got, data) {
				errCh <- errors.New("concurrent read bytes differ")
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent read: %v", err)
	}
}

var _ BatchPutter = (*testBatchPutter)(nil)

// hostileSpanRoot stores a correctly hashed chunk whose 8-byte span has the
// given last byte (0x80 decodes to 2^63, a negative int64 inside Bee's joiner)
// and returns its address. A content-addressed store accepts it: BMT hashing
// puts no limit on the span bytes.
func hostileSpanRoot(t *testing.T, mem *chunkstore.Memory, lastSpanByte byte) swarm.Address {
	t.Helper()
	data := make([]byte, swarm.SpanSize+2*swarm.HashSize)
	data[7] = lastSpanByte
	for i := swarm.SpanSize; i < len(data); i++ {
		data[i] = byte(i)
	}
	ch, err := cac.NewWithDataSpan(data)
	if err != nil {
		t.Fatal(err)
	}
	st := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
	if err := mem.Put(context.Background(), ch.WithStamp(st)); err != nil {
		t.Fatal(err)
	}
	return ch.Address()
}

// TestFilesHostileNegativeSpan: a chunk whose span decodes negative must be
// rejected by every read path, never panic and never read as empty content.
func TestFilesHostileNegativeSpan(t *testing.T) {
	for _, last := range []byte{0x80, 0xff} {
		mem := chunkstore.NewMemory()
		root := hostileSpanRoot(t, mem, last)
		f, _ := newTestFiles(mem)
		ref := root.String()
		t.Run("ReadBounded", func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			if b, err := f.ReadBounded(context.Background(), ref, 1<<20); err == nil {
				t.Fatalf("read %d bytes of a hostile object, want an error", len(b))
			}
		})
		t.Run("OpenObject", func(t *testing.T) {
			rc, err := f.OpenObject(context.Background(), ref, 1<<20)
			if err == nil {
				b, rerr := io.ReadAll(rc)
				_ = rc.Close()
				t.Fatalf("opened a hostile object (read %d bytes, err %v), want an open error", len(b), rerr)
			}
		})
	}
}

// blockingSource blocks in Read until released, ignoring the context.
type blockingSource struct{ release chan struct{} }

func (b *blockingSource) Read(p []byte) (int, error) {
	<-b.release
	return 0, io.EOF
}

// TestFilesCancelWhileSourceBlocked: PutStream must return when the context is
// cancelled even though the source is blocked inside Read.
func TestFilesCancelWhileSourceBlocked(t *testing.T) {
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	src := &blockingSource{release: make(chan struct{})}
	defer close(src.release)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := f.PutStream(ctx, src, 1<<20, strings.Repeat("ab", 32))
		done <- err
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("PutStream did not return after cancel while the source was blocked")
	}
}

// TestFilesRootMatchesBeeBuilderDirect: Bee's pipeline builder, called
// directly into a plain store, gives the same root as Files.Put.
func TestFilesRootMatchesBeeBuilderDirect(t *testing.T) {
	for _, n := range []int{0, 1, 4096, 4097, 300 << 10} {
		data := seededData(n, int64(n)+7)
		plain := &sinkPutter{}
		pipe := builder.NewPipelineBuilder(context.Background(), plain, false, redundancy.NONE)
		want, err := builder.FeedPipeline(context.Background(), pipe, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		f, _ := newTestFiles(chunkstore.NewMemory())
		got, err := f.Put(context.Background(), data, strings.Repeat("ab", 32))
		if err != nil {
			t.Fatal(err)
		}
		if got != want.String() {
			t.Fatalf("n=%d: root %s, Bee builder %s", n, got, want)
		}
	}
}

type sinkPutter struct{}

func (*sinkPutter) Put(context.Context, swarm.Chunk) error { return nil }

// TestFilesDefaultBoundIs8MiB pins the legacy document bound.
func TestFilesDefaultBoundIs8MiB(t *testing.T) {
	mem := chunkstore.NewMemory()
	f, _ := newTestFiles(mem)
	ok, err := f.Put(context.Background(), make([]byte, 8<<20), strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Read(context.Background(), ok); err != nil {
		t.Fatalf("8 MiB read: %v", err)
	}
	big, err := f.Put(context.Background(), make([]byte, 8<<20+1), strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Read(context.Background(), big); !errors.Is(err, ErrObjectTooLarge) {
		t.Fatalf("8 MiB + 1 read: err = %v, want ErrObjectTooLarge", err)
	}
}
