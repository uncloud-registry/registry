package stamper

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const (
	segMagicOff     = 0
	segVersionOff   = 4
	segFlagsOff     = 5
	segReservedOff  = 6
	segPreviousOff  = 8
	segFirstSeqOff  = 40
	segCountOff     = 48
	segAdvanceOff   = 52
	segBatchIDOff   = 54
	segRootParamOff = 86
	segNonRootHdr   = 86
	segRootHdr      = 89
)

func testBatchID(b byte) [32]byte {
	var id [32]byte
	for i := range id {
		id[i] = b
	}
	return id
}

func testAddr(seed byte) [32]byte {
	var a [32]byte
	for i := range a {
		a[i] = seed + byte(i)
	}
	return a
}

func prevOf(ref swarm.Address) [32]byte {
	var p [32]byte
	copy(p[:], ref.Bytes())
	return p
}

func testSwarmAddr(seed byte) swarm.Address {
	a := testAddr(seed)
	return swarm.NewAddress(a[:])
}

func testEntries(n int, seed byte) [][32]byte {
	out := make([][32]byte, n)
	for i := range out {
		var a [32]byte
		a[0] = seed
		a[1] = byte(i)
		a[2] = byte(i >> 8)
		out[i] = a
	}
	return out
}

func putU16(b []byte, off int, v uint16) { binary.BigEndian.PutUint16(b[off:], v) }
func putU32(b []byte, off int, v uint32) { binary.BigEndian.PutUint32(b[off:], v) }
func putU64(b []byte, off int, v uint64) { binary.BigEndian.PutUint64(b[off:], v) }

func mustEncode(t *testing.T, s Segment) []byte {
	t.Helper()
	data, err := EncodeSegment(s)
	if err != nil {
		t.Fatalf("EncodeSegment(%+v): %v", s, err)
	}
	return data
}

func TestSegmentRoundTrip(t *testing.T) {
	batchID := testBatchID(0x11)
	cases := []struct {
		name string
		seg  Segment
	}{
		{
			name: "root",
			seg: Segment{
				FirstSeq: 1,
				BatchID:  batchID,
				Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
				Entries:  testEntries(3, 1),
			},
		},
		{
			name: "non-root",
			seg: Segment{
				Previous: testAddr(0x22),
				FirstSeq: 7,
				BatchID:  batchID,
				Entries:  testEntries(2, 2),
			},
		},
		{
			name: "restore marker",
			seg: Segment{
				Previous: testAddr(0x33),
				FirstSeq: 9,
				Restore:  true,
				Advance:  3,
				BatchID:  batchID,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := mustEncode(t, tc.seg)
			got, err := DecodeSegment(data, batchID)
			if err != nil {
				t.Fatalf("DecodeSegment: %v", err)
			}
			if !reflect.DeepEqual(got, tc.seg) {
				t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, tc.seg)
			}
		})
	}
}

func TestSegmentSizes(t *testing.T) {
	batchID := testBatchID(0x44)
	entries := testEntries(8192, 9)

	nonRoot := Segment{Previous: testAddr(1), FirstSeq: 1, BatchID: batchID, Entries: entries}
	if got := len(mustEncode(t, nonRoot)); got != 8192*32+segNonRootHdr {
		t.Fatalf("non-root size = %d, want %d", got, 8192*32+segNonRootHdr)
	}

	root := Segment{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  entries,
	}
	if got := len(mustEncode(t, root)); got != 8192*32+segRootHdr {
		t.Fatalf("root size = %d, want %d", got, 8192*32+segRootHdr)
	}
}

// TestSegmentRejections mutates one field of a valid encoding per rule and
// asserts the decoder rejects it wrapping ErrBadSegment.
func TestSegmentRejections(t *testing.T) {
	batchID := testBatchID(0x55)
	otherID := testBatchID(0x66)

	validNonRoot := func() []byte {
		return mustEncode(t, Segment{
			Previous: testAddr(0x10),
			FirstSeq: 5,
			BatchID:  batchID,
			Entries:  testEntries(2, 3),
		})
	}
	validRoot := func() []byte {
		return mustEncode(t, Segment{
			FirstSeq: 1,
			BatchID:  batchID,
			Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
			Entries:  testEntries(1, 4),
		})
	}
	validRestore := func() []byte {
		return mustEncode(t, Segment{
			Previous: testAddr(0x20),
			FirstSeq: 6,
			Restore:  true,
			Advance:  3,
			BatchID:  batchID,
		})
	}
	zeroPrevious := func(d []byte) { clear(d[segPreviousOff : segPreviousOff+32]) }

	cases := []struct {
		name string
		data []byte
		want [32]byte
	}{
		{"wrong magic", func() []byte { d := validNonRoot(); d[segMagicOff] = 'X'; return d }(), batchID},
		{"wrong version", func() []byte { d := validNonRoot(); d[segVersionOff] = 2; return d }(), batchID},
		{"nonzero reserved", func() []byte { d := validNonRoot(); d[segReservedOff] = 1; return d }(), batchID},
		{"unknown flag bit", func() []byte { d := validNonRoot(); d[segFlagsOff] |= 0x04; return d }(), batchID},
		{"length too long", append(validNonRoot(), 0), batchID},
		{"length too short", validNonRoot()[:len(validNonRoot())-1], batchID},
		{"advance without restore", func() []byte { d := validNonRoot(); putU16(d, segAdvanceOff, 1); return d }(), batchID},
		{"restore without advance", func() []byte { d := validRestore(); putU16(d, segAdvanceOff, 0); return d }(), batchID},
		{"restore with entries", func() []byte {
			d := validNonRoot()
			d[segFlagsOff] |= 0x02
			putU16(d, segAdvanceOff, 3)
			return d
		}(), batchID},
		{"batch id mismatch", validNonRoot(), otherID},
		{"first seq zero", func() []byte { d := validNonRoot(); putU64(d, segFirstSeqOff, 0); return d }(), batchID},
		{"root with previous", func() []byte { d := validRoot(); d[segPreviousOff] = 1; return d }(), batchID},
		{"previous zero without root", func() []byte { d := validNonRoot(); zeroPrevious(d); return d }(), batchID},
		{"depth too small", func() []byte { d := validRoot(); d[segRootParamOff] = 16; return d }(), batchID},
		{"depth too large", func() []byte { d := validRoot(); d[segRootParamOff] = 41; return d }(), batchID},
		{"bucket depth wrong", func() []byte { d := validRoot(); d[segRootParamOff+1] = 15; return d }(), batchID},
		{"immutable not 0/1", func() []byte { d := validRoot(); d[segRootParamOff+2] = 2; return d }(), batchID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DecodeSegment(tc.data, tc.want)
			if !errors.Is(err, ErrBadSegment) {
				t.Fatalf("DecodeSegment error = %v, want wrapping ErrBadSegment", err)
			}
		})
	}
}

func TestSegmentTruncation(t *testing.T) {
	batchID := testBatchID(0x77)
	data := mustEncode(t, Segment{Previous: testAddr(0x40), FirstSeq: 1, BatchID: batchID, Entries: testEntries(4, 7)})
	for n := 0; n < len(data); n++ {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("DecodeSegment panicked at prefix %d: %v", n, r)
				}
			}()
			if _, err := DecodeSegment(data[:n], batchID); !errors.Is(err, ErrBadSegment) {
				t.Fatalf("prefix %d: error = %v, want ErrBadSegment", n, err)
			}
		}()
	}
}

func TestSegmentHugeCountNoAlloc(t *testing.T) {
	batchID := testBatchID(0x88)
	data := mustEncode(t, Segment{Previous: testAddr(0x30), FirstSeq: 1, BatchID: batchID})
	putU32(data, segCountOff, 0xFFFFFFFF)

	if _, err := DecodeSegment(data, batchID); !errors.Is(err, ErrBadSegment) {
		t.Fatalf("huge count error = %v, want ErrBadSegment", err)
	}
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = DecodeSegment(data, batchID)
	})
	if allocs > 16 {
		t.Fatalf("huge count allocated %v times, want a small bound", allocs)
	}
}

func sha256Sum(data []byte) []byte {
	s := sha256.Sum256(data)
	return s[:]
}

// walkSink stores encoded segments under their sha256 ref and can also place a
// segment under an arbitrary ref, so chain tests can build a loop.
type walkSink struct {
	mu   sync.Mutex
	segs map[string][]byte
}

func newWalkSink() *walkSink { return &walkSink{segs: map[string][]byte{}} }

func (w *walkSink) PutSegment(_ context.Context, _ [32]byte, data []byte) (swarm.Address, error) {
	ref := swarm.NewAddress(sha256Sum(data))
	w.putAt(ref, data)
	return ref, nil
}

func (w *walkSink) putAt(ref swarm.Address, data []byte) {
	w.mu.Lock()
	w.segs[string(ref.Bytes())] = data
	w.mu.Unlock()
}

func (w *walkSink) PublishHead(context.Context, [32]byte, swarm.Address) error { return nil }

func (w *walkSink) ReadHead(context.Context, [32]byte) (swarm.Address, bool, error) {
	return swarm.ZeroAddress, false, nil
}

func (w *walkSink) ReadSegment(_ context.Context, ref swarm.Address) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, ok := w.segs[string(ref.Bytes())]
	if !ok {
		return nil, fmt.Errorf("missing: %w", ErrSegmentNotFound)
	}
	return data, nil
}

func (w *walkSink) mustPut(t *testing.T, batchID [32]byte, seg Segment) swarm.Address {
	t.Helper()
	ref, err := w.PutSegment(context.Background(), batchID, mustEncode(t, seg))
	if err != nil {
		t.Fatalf("PutSegment: %v", err)
	}
	return ref
}

func TestChainWalk(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0x99)
	sink := newWalkSink()

	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}, Entries: testEntries(3, 1)}
	rootRef := sink.mustPut(t, batchID, root)

	data1 := Segment{Previous: prevOf(rootRef), FirstSeq: 4, BatchID: batchID, Entries: testEntries(2, 2)}
	data1Ref := sink.mustPut(t, batchID, data1)

	restore := Segment{Previous: prevOf(data1Ref), FirstSeq: 6, Restore: true, Advance: 3, BatchID: batchID}
	restoreRef := sink.mustPut(t, batchID, restore)

	data2 := Segment{Previous: prevOf(restoreRef), FirstSeq: 6, BatchID: batchID, Entries: testEntries(2, 3)}
	data2Ref := sink.mustPut(t, batchID, data2)

	got, err := WalkChain(ctx, sink, batchID, data2Ref, 0, 0)
	if err != nil {
		t.Fatalf("WalkChain: %v", err)
	}
	want := []Segment{root, data1, restore, data2}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("walk mismatch:\n got %+v\nwant %+v", got, want)
	}
}

func TestChainLoop(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xAA)
	sink := newWalkSink()

	// a <-> b, stored under fixed refs so the cycle is representable. b's
	// FirstSeq makes contiguity hold, isolating the loop detection.
	refA := testSwarmAddr(0xA0)
	refB := testSwarmAddr(0xB0)
	a := Segment{Previous: prevOf(refB), FirstSeq: 2, BatchID: batchID, Entries: testEntries(1, 2)}
	sink.putAt(refA, mustEncode(t, a))
	b := Segment{Previous: prevOf(refA), FirstSeq: 1, BatchID: batchID, Entries: testEntries(1, 1)}
	sink.putAt(refB, mustEncode(t, b))

	if _, err := WalkChain(ctx, sink, batchID, refA, 0, 0); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("loop error = %v, want ErrChainBroken", err)
	} else if !strings.Contains(err.Error(), "revisited") {
		t.Fatalf("loop error = %v, want the loop message", err)
	}
}

func TestChainTooLong(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xBB)
	sink := newWalkSink()

	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}}
	prev := sink.mustPut(t, batchID, root)
	var newest swarm.Address
	for i := 0; i < 3; i++ {
		seg := Segment{Previous: prevOf(prev), FirstSeq: uint64(i + 1), BatchID: batchID, Entries: testEntries(1, byte(i))}
		newest = sink.mustPut(t, batchID, seg)
		prev = newest
	}

	if _, err := WalkChain(ctx, sink, batchID, newest, 3, 0); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("too-long error = %v, want ErrChainBroken", err)
	} else if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("too-long error = %v, want the hop-count message", err)
	}
}

func TestChainBatchIDMismatch(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xCC)
	other := testBatchID(0xDD)
	sink := newWalkSink()

	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}}
	rootRef := sink.mustPut(t, batchID, root)

	bad := Segment{Previous: prevOf(rootRef), FirstSeq: 1, BatchID: other, Entries: testEntries(1, 1)}
	badRef := sink.mustPut(t, other, bad)

	_, err := WalkChain(ctx, sink, batchID, badRef, 0, 0)
	if !errors.Is(err, ErrBadSegment) {
		t.Fatalf("mismatch error = %v, want wrapping ErrBadSegment", err)
	}
}

func TestChainContiguityGapAndOverlap(t *testing.T) {
	batchID := testBatchID(0xEE)
	ctx := context.Background()

	build := func(t *testing.T, childFirst uint64) (SegmentSink, swarm.Address) {
		sink := newWalkSink()
		root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}, Entries: testEntries(2, 1)}
		rootRef := sink.mustPut(t, batchID, root)
		child := Segment{Previous: prevOf(rootRef), FirstSeq: childFirst, BatchID: batchID, Entries: testEntries(1, 2)}
		return sink, sink.mustPut(t, batchID, child)
	}

	t.Run("gap", func(t *testing.T) {
		sink, head := build(t, 4) // root covers seq 1,2; expected child 3
		if _, err := WalkChain(ctx, sink, batchID, head, 0, 0); !errors.Is(err, ErrChainBroken) {
			t.Fatalf("gap error = %v, want ErrChainBroken", err)
		}
	})
	t.Run("overlap", func(t *testing.T) {
		sink, head := build(t, 2) // expected 3
		if _, err := WalkChain(ctx, sink, batchID, head, 0, 0); !errors.Is(err, ErrChainBroken) {
			t.Fatalf("overlap error = %v, want ErrChainBroken", err)
		}
	})
}

func TestChainMissingSegment(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xF1)
	sink := newWalkSink()
	missing := testAddr(0x7E)

	_, err := WalkChain(ctx, sink, batchID, swarm.NewAddress(missing[:]), 0, 0)
	if !errors.Is(err, ErrSegmentNotFound) {
		t.Fatalf("missing error = %v, want wrapping ErrSegmentNotFound", err)
	}
}

func TestChainCancelled(t *testing.T) {
	batchID := testBatchID(0xF2)
	sink := newWalkSink()
	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}}
	head := sink.mustPut(t, batchID, root)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := WalkChain(ctx, sink, batchID, head, 0, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled error = %v, want wrapping context.Canceled", err)
	}
}

func TestMemorySinkRoundTrip(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0x01)
	sink := &MemorySink{}
	data := []byte("hello segment")

	ref, err := sink.PutSegment(ctx, batchID, data)
	if err != nil {
		t.Fatalf("PutSegment: %v", err)
	}
	got, err := sink.ReadSegment(ctx, ref)
	if err != nil {
		t.Fatalf("ReadSegment: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("ReadSegment = %q, want %q", got, data)
	}
	if !ref.Equal(swarm.NewAddress(sha256Sum(data))) {
		t.Fatalf("ref = %s, want sha256", ref)
	}

	if _, ok, err := sink.ReadHead(ctx, batchID); err != nil || ok {
		t.Fatalf("ReadHead before publish = (ok=%v, err=%v), want (false,nil)", ok, err)
	}
	if err := sink.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatalf("PublishHead: %v", err)
	}
	head, ok, err := sink.ReadHead(ctx, batchID)
	if err != nil || !ok || !head.Equal(ref) {
		t.Fatalf("ReadHead = (%v, %v, %v), want ref", head, ok, err)
	}

	if _, err := sink.ReadSegment(ctx, testSwarmAddr(0xAB)); !errors.Is(err, ErrSegmentNotFound) {
		t.Fatalf("unknown ReadSegment error = %v, want ErrSegmentNotFound", err)
	}
}

func TestMemorySinkHooks(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0x02)
	hookErr := errors.New("hook boom")

	putCalls := 0
	sink := &MemorySink{BeforePut: func(context.Context) error { putCalls++; return hookErr }}
	if _, err := sink.PutSegment(ctx, batchID, []byte("x")); !errors.Is(err, hookErr) {
		t.Fatalf("PutSegment error = %v, want hook error", err)
	}
	if _, err := sink.ReadSegment(ctx, swarm.NewAddress(sha256Sum([]byte("x")))); err == nil {
		t.Fatalf("failed PutSegment stored the segment")
	}
	if putCalls != 1 {
		t.Fatalf("BeforePut calls = %d, want 1", putCalls)
	}

	pubCalls := 0
	sink2 := &MemorySink{BeforePublish: func(context.Context) error { pubCalls++; return hookErr }}
	if err := sink2.PublishHead(ctx, batchID, testSwarmAddr(1)); !errors.Is(err, hookErr) {
		t.Fatalf("PublishHead error = %v, want hook error", err)
	}
	if _, ok, _ := sink2.ReadHead(ctx, batchID); ok {
		t.Fatalf("failed PublishHead changed the head")
	}
	if pubCalls != 1 {
		t.Fatalf("BeforePublish calls = %d, want 1", pubCalls)
	}
}

func TestMemorySinkConcurrentPuts(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0x03)
	sink := &MemorySink{}

	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			data := []byte(fmt.Sprintf("segment-%d", i))
			ref, err := sink.PutSegment(ctx, batchID, data)
			if err != nil {
				t.Errorf("PutSegment: %v", err)
				return
			}
			got, err := sink.ReadSegment(ctx, ref)
			if err != nil || !bytes.Equal(got, data) {
				t.Errorf("ReadSegment(%d) = %q, %v", i, got, err)
			}
		}(i)
	}
	wg.Wait()
}

// A chain whose oldest segment does not start at seq 1 is missing the entries
// before it; replaying it would hand out wrong bucket indexes.
func TestChainRootMustStartAtSeqOne(t *testing.T) {
	batchID := testBatchID(0xBB)
	sink := newWalkSink()
	root := Segment{FirstSeq: 5, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}, Entries: testEntries(2, 1)}
	rootRef := sink.mustPut(t, batchID, root)
	if _, err := WalkChain(context.Background(), sink, batchID, rootRef, 0, 0); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("root at seq 5: err = %v, want ErrChainBroken", err)
	}
}

func TestSegmentRootAndRestoreRejected(t *testing.T) {
	s := Segment{FirstSeq: 1, BatchID: testBatchID(0xC1), Restore: true, Advance: 3,
		Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}}
	if _, err := EncodeSegment(s); !errors.Is(err, ErrBadSegment) {
		t.Fatalf("encode root+restore: %v, want ErrBadSegment", err)
	}
	// Hand-built bytes: a valid root header with the restore bit and advance set.
	data := mustEncode(t, Segment{FirstSeq: 1, BatchID: s.BatchID, Root: s.Root, Entries: testEntries(1, 1)})
	data = data[:segmentHeaderRoot]
	data[5] |= 2
	putU16(data, 52, 3)
	putU32(data, segCountOff, 0)
	if _, err := DecodeSegment(data, s.BatchID); !errors.Is(err, ErrBadSegment) {
		t.Fatalf("decode root+restore: %v, want ErrBadSegment", err)
	}
}

func TestChainEntryBudget(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xC2)
	sink := newWalkSink()
	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 17, BucketDepth: 16, Immutable: true}, Entries: testEntries(4, 1)}
	rootRef := sink.mustPut(t, batchID, root)
	next := Segment{Previous: prevOf(rootRef), FirstSeq: 5, BatchID: batchID, Entries: testEntries(4, 2)}
	head := sink.mustPut(t, batchID, next)

	if _, err := WalkChain(ctx, sink, batchID, head, 0, 7); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("8 entries with budget 7: err = %v, want ErrChainBroken", err)
	}
	if got, err := WalkChain(ctx, sink, batchID, head, 0, 8); err != nil || len(got) != 2 {
		t.Fatalf("8 entries with budget 8: %v, %d segments", err, len(got))
	}
}

// A chain cannot hold more reservations than the batch has slots.
func TestChainEntriesExceedBatchCapacity(t *testing.T) {
	ctx := context.Background()
	batchID := testBatchID(0xC3)
	sink := newWalkSink()
	capacity := 1 << 17
	root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 17, BucketDepth: 16, Immutable: true}, Entries: testEntries(capacity, 1)}
	rootRef := sink.mustPut(t, batchID, root)
	over := Segment{Previous: prevOf(rootRef), FirstSeq: uint64(capacity) + 1, BatchID: batchID, Entries: testEntries(1, 2)}
	head := sink.mustPut(t, batchID, over)
	if _, err := WalkChain(ctx, sink, batchID, head, 0, 0); !errors.Is(err, ErrChainBroken) {
		t.Fatalf("capacity+1 entries: err = %v, want ErrChainBroken", err)
	}
	if _, err := WalkChain(ctx, sink, batchID, rootRef, 0, 0); err != nil {
		t.Fatalf("exactly capacity entries: %v", err)
	}
}

func TestMemorySinkHeadIsCopied(t *testing.T) {
	ctx := context.Background()
	m := &MemorySink{}
	batchID := testBatchID(0xC4)
	ref := testSwarmAddr(0x77)
	want := append([]byte(nil), ref.Bytes()...)
	if err := m.PublishHead(ctx, batchID, ref); err != nil {
		t.Fatal(err)
	}
	ref.Bytes()[0] ^= 0xff // caller reuses its buffer after publishing
	got, ok, err := m.ReadHead(ctx, batchID)
	if err != nil || !ok || !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("head after caller mutation = %x, want %x (%v)", got.Bytes(), want, err)
	}
	got.Bytes()[0] ^= 0xff // reader mutates what it was handed
	again, _, _ := m.ReadHead(ctx, batchID)
	if !bytes.Equal(again.Bytes(), want) {
		t.Fatal("ReadHead handed out the stored slice")
	}
}
