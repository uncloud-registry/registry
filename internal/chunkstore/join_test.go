package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"strconv"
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

// 4. A chunk whose content does not match its address must not yield bad bytes.
type tamperingGetter struct {
	g    storage.Getter
	addr swarm.Address
	ch   swarm.Chunk
}

func (t tamperingGetter) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if a.Equal(t.addr) {
		return swarm.NewChunk(t.addr, append([]byte(nil), t.ch.Data()...)), nil
	}
	return t.g.Get(ctx, a)
}

func TestJoinTamperedChunkFails(t *testing.T) {
	const size = 1 << 20
	mem := NewMemory()
	root, err := Split(context.Background(), newSplitPutter(mem), bytes.NewReader(seededBytes(t, size, 10)), redundancy.NONE)
	if err != nil {
		t.Fatalf("split: %v", err)
	}

	// A second file of identical size: serving its root data under the first
	// root's address means every child reference points at a missing chunk.
	memOther := NewMemory()
	rootOther, err := Split(context.Background(), newSplitPutter(memOther), bytes.NewReader(seededBytes(t, size, 11)), redundancy.NONE)
	if err != nil {
		t.Fatalf("split other: %v", err)
	}
	otherRoot, err := memOther.Get(context.Background(), rootOther)
	if err != nil {
		t.Fatalf("get other root: %v", err)
	}

	tampered := tamperingGetter{g: mem, addr: root, ch: otherRoot}
	rc, _, err := Join(context.Background(), tampered, root, redundancy.NONE)
	if err == nil {
		_, err = io.ReadAll(rc)
		rc.Close()
	}
	if err == nil {
		t.Fatal("join returned data from a chunk that does not match its address")
	}
	t.Logf("tampered read failed with: %v", err)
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
