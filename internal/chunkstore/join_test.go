package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/bmt"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// testChunks and testDelete are unexported test-only helpers on Memory. They
// add no production API; they exist so tests can inspect and corrupt the store.
func (s *Memory) testChunks() []swarm.Chunk {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]swarm.Chunk, 0, len(s.m))
	for _, ch := range s.m {
		out = append(out, ch)
	}
	return out
}

func (s *Memory) testDelete(a swarm.Address) {
	s.mu.Lock()
	delete(s.m, a.ByteString())
	s.mu.Unlock()
}

func seededBytes(t *testing.T, n int, seed int64) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.New(rand.NewSource(seed)).Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func newSplitPutter(mem *Memory) storage.Putter {
	return NewStampingPutter(mem, &fakeStamper{stamp: fixedStamp()})
}

// firstLeafAddress walks down the first reference of each intermediate chunk
// until it reaches a leaf data chunk (span <= ChunkSize).
func firstLeafAddress(t *testing.T, g storage.Getter, root swarm.Address) swarm.Address {
	t.Helper()
	addr := root
	for {
		ch, err := g.Get(context.Background(), addr)
		if err != nil {
			t.Fatalf("descend %s: %v", addr, err)
		}
		_, spanBytes := redundancy.DecodeSpan(ch.Data()[:swarm.SpanSize])
		span := int64(bmt.LengthFromSpan(spanBytes))
		payload := ch.Data()[swarm.SpanSize:]
		if span <= swarm.ChunkSize {
			return addr
		}
		if len(payload) < swarm.HashSize {
			t.Fatalf("intermediate chunk %s payload too short: %d", addr, len(payload))
		}
		addr = swarm.NewAddress(append([]byte(nil), payload[:swarm.HashSize]...))
	}
}

// leafSubstitute picks a different full-size leaf data chunk (span within one
// chunk), never an intermediate chunk, and the choice is deterministic.
func leafSubstitute(t *testing.T, mem *Memory, not swarm.Address, like swarm.Chunk) swarm.Chunk {
	t.Helper()
	var best swarm.Chunk
	for _, ch := range mem.testChunks() {
		if ch.Address().Equal(not) || len(ch.Data()) != len(like.Data()) {
			continue
		}
		_, sb := redundancy.DecodeSpan(ch.Data()[:swarm.SpanSize])
		if int64(bmt.LengthFromSpan(sb)) > swarm.ChunkSize {
			continue
		}
		if best == nil || ch.Address().String() < best.Address().String() {
			best = ch
		}
	}
	if best == nil {
		t.Fatal("no same-size leaf substitute chunk")
	}
	return best
}

// firstLeafPath returns the set of addresses on the first-reference path from
// root down to the first leaf data chunk: every chunk a read at offset zero of a
// few bytes must fetch.
func firstLeafPath(t *testing.T, g storage.Getter, root swarm.Address) map[string]bool {
	t.Helper()
	path := map[string]bool{}
	addr := root
	for {
		path[addr.ByteString()] = true
		ch, err := g.Get(context.Background(), addr)
		if err != nil {
			t.Fatalf("descend %s: %v", addr, err)
		}
		_, spanBytes := redundancy.DecodeSpan(ch.Data()[:swarm.SpanSize])
		span := int64(bmt.LengthFromSpan(spanBytes))
		if span <= swarm.ChunkSize {
			return path
		}
		payload := ch.Data()[swarm.SpanSize:]
		if len(payload) < swarm.HashSize {
			t.Fatalf("intermediate chunk %s payload too short: %d", addr, len(payload))
		}
		addr = swarm.NewAddress(append([]byte(nil), payload[:swarm.HashSize]...))
	}
}

func readAll(t *testing.T, rc io.ReadCloser) []byte {
	t.Helper()
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	return got
}

// 1. Round trip NONE: 3 MB of seeded pseudo-random bytes.
func TestJoinRoundTripNone(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 1)
	mem := NewMemory()

	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	for _, ch := range mem.testChunks() {
		if ch.Stamp() == nil {
			t.Fatalf("stored chunk %s has no stamp", ch.Address())
		}
	}

	rc, gotSize, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if gotSize != int64(size) {
		t.Fatalf("reported size = %d, want %d", gotSize, size)
	}
	if got := readAll(t, rc); !bytes.Equal(got, data) {
		t.Fatal("round trip bytes differ")
	}
}

// 2. Edge sizes.
func TestJoinEdgeSizes(t *testing.T) {
	for _, size := range []int{1, swarm.ChunkSize, swarm.ChunkSize + 1, swarm.ChunkSize * 128, swarm.ChunkSize*128 + 1} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			data := seededBytes(t, size, int64(size))
			mem := NewMemory()
			root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
			if err != nil {
				t.Fatalf("split: %v", err)
			}
			rc, gotSize, err := Join(context.Background(), mem, root, redundancy.NONE)
			if err != nil {
				t.Fatalf("join: %v", err)
			}
			if gotSize != int64(size) {
				t.Fatalf("reported size = %d, want %d", gotSize, size)
			}
			if got := readAll(t, rc); !bytes.Equal(got, data) {
				t.Fatalf("round trip bytes differ for size %d", size)
			}
		})
	}
}

// 2b. Empty input: Bee does NOT error; it stores one root chunk with span 0 and
// Join reports size 0, reading EOF immediately.
func TestJoinEmptyRoundTrip(t *testing.T) {
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(nil), redundancy.NONE)
	if err != nil {
		t.Fatalf("split empty: %v", err)
	}
	if mem.Len() != 1 {
		t.Fatalf("empty split stored %d chunks, want 1 root chunk", mem.Len())
	}
	rc, gotSize, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join empty: %v", err)
	}
	if gotSize != 0 {
		t.Fatalf("reported size = %d, want 0", gotSize)
	}
	if got := readAll(t, rc); len(got) != 0 {
		t.Fatalf("read %d bytes for empty file", len(got))
	}
}

func TestSplitInvalidLevel(t *testing.T) {
	mem := NewMemory()
	if _, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader([]byte("x")), redundancy.Level(99)); err == nil {
		t.Fatal("Split accepted an invalid redundancy level")
	}
}

// 3a. MEDIUM: parity is produced, a deleted data chunk is recovered on read.
func TestJoinRedundancyMediumRecovers(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 2)

	memNone := NewMemory()
	rootNone, err := Split(context.Background(), newSplitPutter(memNone), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split none: %v", err)
	}
	_ = rootNone

	memMed := NewMemory()
	rootMed, err := Split(context.Background(), newSplitPutter(memMed), bytes.NewReader(data), redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("split medium: %v", err)
	}
	if memMed.Len() <= memNone.Len() {
		t.Fatalf("MEDIUM stored %d chunks, NONE %d; no parity produced", memMed.Len(), memNone.Len())
	}

	leaf := firstLeafAddress(t, memMed, rootMed)
	memMed.testDelete(leaf)

	// Recovery works with Bee's default getter config (DATA strategy, non-strict
	// fallback); the parity level is decoded from the root span, so replicaLevel
	// is NONE here.
	rc, gotSize, err := Join(context.Background(), memMed, rootMed, redundancy.NONE)
	if err != nil {
		t.Fatalf("join medium: %v", err)
	}
	if gotSize != int64(size) {
		t.Fatalf("reported size = %d, want %d", gotSize, size)
	}
	if got := readAll(t, rc); !bytes.Equal(got, data) {
		t.Fatal("recovered bytes differ")
	}
}

// 3b. NONE: the same deletion is not recoverable.
func TestJoinNoneMissingChunkFails(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 3)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	leaf := firstLeafAddress(t, mem, root)
	mem.testDelete(leaf)

	rc, _, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err == nil {
		_, err = io.ReadAll(rc)
		rc.Close()
	}
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want storage.ErrNotFound, got %v", err)
	}
}

// 4a. Over a Gateway the wrong content never reaches the reader: the gateway
// recomputes the address and rejects the mismatch, so the read fails.
func TestJoinOverGatewayRejectsWrongLeaf(t *testing.T) {
	const size = 1 << 20
	data := seededBytes(t, size, 10)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	// Tamper the leaf at offset zero so no data is read before the failure.
	tampered := firstLeafAddress(t, mem, root)
	tamperedChunk, err := mem.Get(context.Background(), tampered)
	if err != nil {
		t.Fatalf("get tampered leaf: %v", err)
	}
	substitute := leafSubstitute(t, mem, tampered, tamperedChunk)

	b := newBee(t)
	b.mu.Lock()
	for _, ch := range mem.testChunks() {
		b.chunks[ch.Address().String()] = append([]byte(nil), ch.Data()...)
	}
	// Serve a different valid chunk's bytes (same size) under the chosen leaf.
	b.chunks[tampered.String()] = append([]byte(nil), substitute.Data()...)
	b.mu.Unlock()

	gws := NewGateways([]*Gateway{b.gw}, Config{Attempts: 1, FailAfter: 1000})
	rc, _, err := Join(context.Background(), gws, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join (root only): %v", err)
	}
	got, readErr := io.ReadAll(rc)
	rc.Close()
	if readErr == nil {
		t.Fatalf("read of a tampered leaf returned no error, got %d bytes", len(got))
	}
	if bytes.Contains(got, substitute.Data()[swarm.SpanSize:]) {
		t.Fatal("wrong chunk bytes reached the reader")
	}
}

// 4b. Join does not verify chunk content addresses: over a bare tampered getter
// the wrong bytes are returned with no error. This pins the contract that
// verification is the Getter's job (Gateways verifies, Memory does not).
type tamperingGetter struct {
	g    storage.Getter
	addr swarm.Address
	data []byte
}

func (t tamperingGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(t.addr) {
		return swarm.NewChunk(t.addr, append([]byte(nil), t.data...)), nil
	}
	return t.g.Get(ctx, a)
}

func TestJoinOverUntrustedGetterDoesNotVerify(t *testing.T) {
	const size = 1 << 20
	data := seededBytes(t, size, 11)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	tamperedAddr := firstLeafAddress(t, mem, root)
	tamperedChunk, err := mem.Get(context.Background(), tamperedAddr)
	if err != nil {
		t.Fatalf("get tampered leaf: %v", err)
	}
	substitute := leafSubstitute(t, mem, tamperedAddr, tamperedChunk)
	tampered := tamperingGetter{g: mem, addr: tamperedAddr, data: substitute.Data()}

	rc, _, err := Join(context.Background(), tampered, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("join over an unverifying getter errored: %v", err)
	}
	if bytes.Equal(got, data) {
		t.Fatal("expected the tampered bytes to differ from the original")
	}
}

// 5. Join must not fetch the whole file up front.
type countingGetter struct {
	g storage.Getter
	n atomic.Int64
}

func (c *countingGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	c.n.Add(1)
	return c.g.Get(ctx, a)
}

func TestJoinStreams(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 5)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	total := mem.Len()

	cg := &countingGetter{g: mem}
	rc, _, err := Join(context.Background(), cg, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer rc.Close()
	buf := make([]byte, swarm.ChunkSize)
	if _, err := io.ReadFull(rc, buf); err != nil {
		t.Fatalf("read first chunk: %v", err)
	}
	if got := int(cg.n.Load()); got >= total/10 {
		t.Fatalf("fetched %d of %d chunks for the first %d bytes; not streaming", got, total, swarm.ChunkSize)
	}
}

// 6. Context cancellation returns promptly.
type blockingGetter struct{}

func (blockingGetter) Get(ctx context.Context, _ swarm.Address) (swarm.Chunk, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestJoinContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	type result struct {
		err error
	}
	done := make(chan result, 1)
	go func() {
		_, _, err := Join(ctx, blockingGetter{}, swarm.NewAddress(make([]byte, swarm.HashSize)), redundancy.NONE)
		done <- result{err: err}
	}()

	select {
	case r := <-done:
		if !errors.Is(r.err, context.DeadlineExceeded) && !errors.Is(r.err, context.Canceled) {
			t.Fatalf("want context error, got %v", r.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Join did not return after context cancellation")
	}
}

// joinGateMarker tags the caller context so foreground reads are recognisable
// from Bee's background prefetch, which derives its context from
// context.Background() and therefore never carries the marker.
type joinGateMarker struct{}

// joinGate serves foreground fetches (marked context) and background fetches on
// the first-leaf path, and parks every other background fetch until its context
// is done, recording how each parked fetch ended. The path must be served or
// Bee's singleflight would make a foreground read wait on a parked prefetch.
type joinGate struct {
	g       storage.Getter
	serve   map[string]bool
	mu      sync.Mutex
	sealed  bool
	blocked int
	errs    []error
	wg      sync.WaitGroup
	started chan struct{}
	once    sync.Once
}

func newJoinGate(g storage.Getter, serve map[string]bool) *joinGate {
	return &joinGate{g: g, serve: serve, started: make(chan struct{})}
}

func (b *joinGate) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if ctx.Value(joinGateMarker{}) != nil || b.serve[a.ByteString()] {
		return b.g.Get(ctx, a)
	}
	b.mu.Lock()
	if b.sealed {
		b.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, context.Canceled
	}
	b.blocked++
	b.wg.Add(1)
	b.mu.Unlock()

	b.once.Do(func() { close(b.started) })
	<-ctx.Done()
	err := ctx.Err()

	b.mu.Lock()
	b.errs = append(b.errs, err)
	b.mu.Unlock()
	b.wg.Done()
	return nil, err
}

// seal stops new fetches from parking (they return the context error) so wg.Wait
// cannot race with a later Add.
func (b *joinGate) seal() {
	b.mu.Lock()
	b.sealed = true
	b.mu.Unlock()
}

func (b *joinGate) recordedErrs() []error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]error(nil), b.errs...)
}

func waitClosed(t *testing.T, ch <-chan struct{}, d time.Duration) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(d):
		t.Fatal("timed out waiting for a background fetch to park")
	}
}

// 6a. Close cancels the scope and releases Bee's background prefetches, which
// ignore the joiner context.
func TestJoinCloseStopsFetches(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 20)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	gate := newJoinGate(mem, firstLeafPath(t, mem, root))
	ctx := context.WithValue(context.Background(), joinGateMarker{}, true)
	rc, _, err := Join(ctx, gate, root, redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("join: %v", err)
	}

	if _, err := io.ReadFull(rc, make([]byte, 64)); err != nil {
		t.Fatalf("read: %v", err)
	}
	waitClosed(t, gate.started, 5*time.Second)

	if err := rc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	gate.seal()
	waitOrFatal(t, &gate.wg, 2*time.Second)

	errs := gate.recordedErrs()
	if len(errs) == 0 {
		t.Fatal("no background fetch was parked")
	}
	for i, e := range errs {
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("parked fetch %d released with %v, want context.Canceled", i, e)
		}
	}
}

// 6b. Cancelling the caller context also releases parked background fetches.
func TestJoinCallerCancelStopsFetches(t *testing.T) {
	const size = 3 << 20
	data := seededBytes(t, size, 21)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	gate := newJoinGate(mem, firstLeafPath(t, mem, root))
	caller, cancelCaller := context.WithCancel(context.Background())
	ctx := context.WithValue(caller, joinGateMarker{}, true)
	rc, _, err := Join(ctx, gate, root, redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer rc.Close()

	if _, err := io.ReadFull(rc, make([]byte, 64)); err != nil {
		t.Fatalf("read: %v", err)
	}
	waitClosed(t, gate.started, 5*time.Second)

	cancelCaller()
	gate.seal()
	waitOrFatal(t, &gate.wg, 2*time.Second)

	errs := gate.recordedErrs()
	if len(errs) == 0 {
		t.Fatal("no background fetch was parked")
	}
	for i, e := range errs {
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("parked fetch %d released with %v, want context.Canceled", i, e)
		}
	}
}

// 6c. After Close the reader refuses reads but still reports its size.
type joinReader interface {
	io.Reader
	io.ReaderAt
	io.Seeker
	io.Closer
	Size() int64
}

func TestJoinIterateAfterCloseFails(t *testing.T) {
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader([]byte("x")), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	rc, _, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	rc.Close()
	it, ok := rc.(interface {
		IterateChunkAddresses(swarm.AddressIterFunc) error
	})
	if !ok {
		t.Fatal("reader lost IterateChunkAddresses")
	}
	err = it.IterateChunkAddresses(func(swarm.Address) error { return nil })
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("iterate after close: want os.ErrClosed, got %v", err)
	}
}

func TestJoinReadAfterClose(t *testing.T) {
	const size = 1 << 20
	data := seededBytes(t, size, 22)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	rc, gotSize, err := Join(context.Background(), mem, root, redundancy.NONE)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	r, ok := rc.(joinReader)
	if !ok {
		t.Fatalf("Join reader does not implement ReadAt/Seek/Size: %T", rc)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	if _, err := r.Read(make([]byte, 8)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Read after close: want os.ErrClosed, got %v", err)
	}
	if _, err := r.ReadAt(make([]byte, 8), 0); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ReadAt after close: want os.ErrClosed, got %v", err)
	}
	if _, err := r.Seek(0, io.SeekStart); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Seek after close: want os.ErrClosed, got %v", err)
	}
	if got := r.Size(); got != int64(size) || got != gotSize {
		t.Fatalf("Size after close = %d, want %d", got, size)
	}
}

// 7. Dispersed replica root: the original root chunk is gone, the replicas read.
func TestJoinReplicaRoot(t *testing.T) {
	const size = 1 << 20
	data := seededBytes(t, size, 7)
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(data), redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	mem.testDelete(root)

	rc, gotSize, err := Join(context.Background(), mem, root, redundancy.MEDIUM)
	if err != nil {
		t.Fatalf("join via replicas: %v", err)
	}
	if gotSize != int64(size) {
		t.Fatalf("reported size = %d, want %d", gotSize, size)
	}
	if got := readAll(t, rc); !bytes.Equal(got, data) {
		t.Fatal("replica root round trip bytes differ")
	}
}
