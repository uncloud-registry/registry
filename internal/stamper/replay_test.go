package stamper

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

// replayTestID is the independent implementation of the Delta-3 surrogate used
// by the tests, deliberately not sharing code with replay.go.
func replayTestID(batchID [32]byte, seq uint64) [32]byte {
	h := sha256.New()
	h.Write([]byte("uss-restore-v1"))
	h.Write(batchID[:])
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq)
	h.Write(buf[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// addrInBucket builds distinct addresses that all hash to the same bucket: only
// addr[0] and addr[1] feed toBucket's high 16 bits.
func addrInBucket(bucket uint16, tag byte) [32]byte {
	var a [32]byte
	a[0] = byte(bucket >> 8)
	a[1] = byte(bucket)
	a[2] = tag
	a[3] = tag
	for i := 4; i < 32; i++ {
		a[i] = tag + byte(i)
	}
	return a
}

func replayRandAddrs(rng *rand.Rand, n int) [][32]byte {
	out := make([][32]byte, n)
	for i := range out {
		var a [32]byte
		rng.Read(a[:])
		out[i] = a
	}
	return out
}

func replayRandPrev(rng *rand.Rand) [32]byte {
	var p [32]byte
	rng.Read(p[:])
	if p == ([32]byte{}) {
		p[0] = 1
	}
	return p
}

// naiveReplay is the independent oracle model: a plain map from bucket to count,
// its own bucket arithmetic, its own surrogate hash, no shared replay code.
func naiveReplay(batchID [32]byte, segs []Segment, bucketDepth, depth uint8) ReplayResult {
	counts := make([]uint32, 1<<bucketDepth)
	seen := map[[32]byte]bool{}
	var rows []ReplayRow
	var lastSeq uint64
	capacity := uint32(1) << (depth - bucketDepth)
	var expected uint64 = 1
	for _, s := range segs {
		if s.FirstSeq != expected {
			panic("naive: first seq mismatch")
		}
		if s.Restore {
			for b := range counts {
				sum := uint64(counts[b]) + uint64(s.Advance)
				if sum > math.MaxUint32 {
					sum = math.MaxUint32
				}
				counts[b] = uint32(sum)
			}
		}
		for i, a := range s.Entries {
			seq := s.FirstSeq + uint64(i)
			b := binary.BigEndian.Uint32(a[:4]) >> (32 - bucketDepth)
			idx := counts[b]
			if idx >= capacity {
				panic("naive: overflow")
			}
			var id [32]byte
			if !seen[a] {
				id = a
				seen[a] = true
			} else {
				id = replayTestID(batchID, seq)
			}
			rows = append(rows, ReplayRow{Seq: seq, Addr: a, ID: id, Bucket: b, Idx: idx})
			counts[b]++
			lastSeq = seq
		}
		expected += uint64(len(s.Entries))
	}
	return ReplayResult{Rows: rows, Counts: counts, LastSeq: lastSeq}
}

// TestReplayOracle drives random chains with random restore markers through both
// ReplayChain and the independent naive model, and demands identical rows.
func TestReplayOracle(t *testing.T) {
	const depth, bucketDepth = 20, 16
	for seed := int64(0); seed < 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		batchID := testBatchID(byte(seed))
		segs := genReplayChain(t, rng, batchID)
		got, err := ReplayChain(segs, bucketDepth, depth)
		if err != nil {
			t.Fatalf("seed %d: ReplayChain: %v", seed, err)
		}
		want := naiveReplay(batchID, segs, bucketDepth, depth)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("seed %d: replay mismatch\n got %+v\nwant %+v", seed, got, want)
		}
	}
}

func genReplayChain(tb testing.TB, rng *rand.Rand, batchID [32]byte) []Segment {
	var segs []Segment
	var seq uint64 = 1

	rootN := rng.Intn(6)
	root := Segment{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  replayRandAddrs(rng, rootN),
	}
	seq += uint64(rootN)
	segs = append(segs, root)

	for nseg := rng.Intn(8); nseg > 0; nseg-- {
		if rng.Intn(3) == 0 {
			segs = append(segs, Segment{
				Previous: replayRandPrev(rng),
				FirstSeq: seq,
				Restore:  true,
				Advance:  uint16(1 + rng.Intn(5)),
				BatchID:  batchID,
			})
			continue
		}
		n := rng.Intn(6)
		segs = append(segs, Segment{
			Previous: replayRandPrev(rng),
			FirstSeq: seq,
			BatchID:  batchID,
			Entries:  replayRandAddrs(rng, n),
		})
		seq += uint64(n)
	}
	for i, s := range segs {
		if _, err := EncodeSegment(s); err != nil {
			tb.Fatalf("generated segment %d is not encodable: %v", i, err)
		}
	}
	return segs
}

// TestReplayMarkerEveryBucket checks a marker advances every counter, including
// buckets with no entries, and applies positionally: rows before it are
// untouched, rows after it land above the advance. Every segment here is one the
// codec accepts (a marker is its own zero-entry segment).
func TestReplayMarkerEveryBucket(t *testing.T) {
	const depth, bucketDepth = 20, 16
	batchID := testBatchID(0x21)
	b0 := addrInBucket(5, 1)
	b1 := addrInBucket(9, 2)
	b2 := addrInBucket(5, 3)

	root := Segment{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: depth, BucketDepth: bucketDepth, Immutable: true},
		Entries:  [][32]byte{b0},
	}
	marker := Segment{Previous: testAddr(0xEE), FirstSeq: 2, Restore: true, Advance: 7, BatchID: batchID}
	after := Segment{Previous: testAddr(0xEF), FirstSeq: 2, BatchID: batchID, Entries: [][32]byte{b1, b2}}
	segs := []Segment{root, marker, after}
	for i, s := range segs {
		if _, err := EncodeSegment(s); err != nil {
			t.Fatalf("segment %d is not encodable: %v", i, err)
		}
	}

	got, err := ReplayChain(segs, bucketDepth, depth)
	if err != nil {
		t.Fatalf("ReplayChain: %v", err)
	}
	if len(got.Rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(got.Rows))
	}
	if got.Rows[0].Idx != 0 {
		t.Fatalf("row before the marker idx = %d, want 0", got.Rows[0].Idx)
	}
	if got.Rows[1].Idx != 7 {
		t.Fatalf("first row after the marker (empty bucket) idx = %d, want 7", got.Rows[1].Idx)
	}
	if got.Rows[2].Idx != 8 {
		t.Fatalf("bucket with a row before the marker idx = %d, want 8 (1 + 7)", got.Rows[2].Idx)
	}
	if got.Counts[5] != 9 || got.Counts[9] != 8 {
		t.Fatalf("counts[5]=%d counts[9]=%d, want 9 and 8", got.Counts[5], got.Counts[9])
	}
	if got.Counts[42] != 7 {
		t.Fatalf("empty bucket 42 count = %d, want 7 (marker advances every bucket)", got.Counts[42])
	}
	if got.LastSeq != 3 {
		t.Fatalf("LastSeq = %d, want 3 (a marker consumes no seq)", got.LastSeq)
	}
}

// TestReplaySameAddrIDs checks the first-seen / surrogate ID rule.
func TestReplaySameAddrIDs(t *testing.T) {
	const depth, bucketDepth = 20, 16
	batchID := testBatchID(0x33)
	a := testAddr(0x40)
	root := Segment{
		FirstSeq: 1,
		BatchID:  batchID,
		Root:     &BatchParams{Depth: depth, BucketDepth: bucketDepth, Immutable: true},
		Entries:  [][32]byte{a, a, a},
	}
	got, err := ReplayChain([]Segment{root}, bucketDepth, depth)
	if err != nil {
		t.Fatalf("ReplayChain: %v", err)
	}
	if len(got.Rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(got.Rows))
	}
	if got.Rows[0].ID != a {
		t.Fatalf("first ID = %x, want the addr %x", got.Rows[0].ID, a)
	}
	want2 := replayTestID(batchID, 2)
	want3 := replayTestID(batchID, 3)
	if got.Rows[1].ID != want2 {
		t.Fatalf("second ID = %x, want surrogate %x", got.Rows[1].ID, want2)
	}
	if got.Rows[2].ID != want3 {
		t.Fatalf("third ID = %x, want surrogate %x", got.Rows[2].ID, want3)
	}
	if want2 == want3 || want2 == a || want3 == a {
		t.Fatalf("surrogates collide: second %x third %x addr %x", want2, want3, a)
	}
}

// TestReplayOverflowAndSaturation checks that overflow fails closed, and that
// the saturating add never wraps.
func TestReplayOverflowAndSaturation(t *testing.T) {
	const bucketDepth = 16
	t.Run("overflow fails", func(t *testing.T) {
		batchID := testBatchID(0x44)
		// depth 17 => capacity 1<<(17-16) == 2.
		root := Segment{
			FirstSeq: 1,
			BatchID:  batchID,
			Root:     &BatchParams{Depth: 17, BucketDepth: bucketDepth, Immutable: true},
			Entries:  [][32]byte{addrInBucket(0, 1), addrInBucket(0, 2), addrInBucket(0, 3)},
		}
		_, err := ReplayChain([]Segment{root}, bucketDepth, 17)
		if !errors.Is(err, ErrReplay) {
			t.Fatalf("overflow error = %v, want wrapping ErrReplay", err)
		}
	})
	t.Run("capacity is exact", func(t *testing.T) {
		batchID := testBatchID(0x45)
		root := Segment{
			FirstSeq: 1,
			BatchID:  batchID,
			Root:     &BatchParams{Depth: 17, BucketDepth: bucketDepth, Immutable: true},
			Entries:  [][32]byte{addrInBucket(0, 1), addrInBucket(0, 2)},
		}
		got, err := ReplayChain([]Segment{root}, bucketDepth, 17)
		if err != nil {
			t.Fatalf("exactly capacity: %v", err)
		}
		if got.Counts[0] != 2 {
			t.Fatalf("count = %d, want 2", got.Counts[0])
		}
	})
	t.Run("saturating add", func(t *testing.T) {
		// The public API caps Advance at 16 bits, so a bucket cannot reach the
		// uint32 ceiling through markers alone in a cheap test; the saturating
		// helper is exercised directly at the boundary instead.
		cases := []struct{ a, b, want uint32 }{
			{math.MaxUint32 - 1, 5, math.MaxUint32},
			{math.MaxUint32, 1, math.MaxUint32},
			{math.MaxUint32, math.MaxUint32, math.MaxUint32},
			{1, 2, 3},
			{0, 0, 0},
		}
		for _, c := range cases {
			if got := addSaturating(c.a, c.b); got != c.want {
				t.Fatalf("addSaturating(%d, %d) = %d, want %d", c.a, c.b, got, c.want)
			}
		}
	})
	t.Run("max advance does not wrap", func(t *testing.T) {
		batchID := testBatchID(0x46)
		root := Segment{FirstSeq: 1, BatchID: batchID, Root: &BatchParams{Depth: 20, BucketDepth: bucketDepth, Immutable: true}}
		m1 := Segment{Previous: testAddr(1), FirstSeq: 1, Restore: true, Advance: math.MaxUint16, BatchID: batchID}
		m2 := Segment{Previous: testAddr(2), FirstSeq: 1, Restore: true, Advance: math.MaxUint16, BatchID: batchID}
		got, err := ReplayChain([]Segment{root, m1, m2}, bucketDepth, 20)
		if err != nil {
			t.Fatalf("ReplayChain: %v", err)
		}
		if got.Counts[0] != 2*math.MaxUint16 {
			t.Fatalf("count = %d, want %d (no wrap)", got.Counts[0], 2*math.MaxUint16)
		}
	})
}

// TestReplayDeterminism checks a pure replay is stable, and that a trailing
// marker does not disturb previously replayed rows.
func TestReplayDeterminism(t *testing.T) {
	const depth, bucketDepth = 20, 16
	rng := rand.New(rand.NewSource(0xD37))
	batchID := testBatchID(0x55)
	segs := genReplayChain(t, rng, batchID)

	r1, err := ReplayChain(segs, bucketDepth, depth)
	if err != nil {
		t.Fatalf("first ReplayChain: %v", err)
	}
	r2, err := ReplayChain(segs, bucketDepth, depth)
	if err != nil {
		t.Fatalf("second ReplayChain: %v", err)
	}
	if !reflect.DeepEqual(r1, r2) {
		t.Fatalf("replaying twice differs:\n first %+v\nsecond %+v", r1, r2)
	}

	// Extend with a trailing marker whose FirstSeq is the next expected seq.
	var total uint64
	for _, s := range segs {
		total += uint64(len(s.Entries))
	}
	trailing := Segment{Previous: testAddr(0xAB), FirstSeq: 1 + total, Restore: true, Advance: 3, BatchID: batchID}
	ext := append(append([]Segment(nil), segs...), trailing)

	r3, err := ReplayChain(ext, bucketDepth, depth)
	if err != nil {
		t.Fatalf("extended ReplayChain: %v", err)
	}
	if !reflect.DeepEqual(r3.Rows, r1.Rows) {
		t.Fatalf("trailing marker changed rows:\n got %+v\nwant %+v", r3.Rows, r1.Rows)
	}
	if r3.LastSeq != r1.LastSeq {
		t.Fatalf("trailing marker changed LastSeq: %d, want %d", r3.LastSeq, r1.LastSeq)
	}
}

// TestReplayInputValidation checks the empty-chain and schema-range rejections.
func TestReplayInputValidation(t *testing.T) {
	root := Segment{FirstSeq: 1, BatchID: testBatchID(0x60), Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}}

	if _, err := ReplayChain(nil, 16, 20); !errors.Is(err, ErrReplay) {
		t.Fatalf("empty chain error = %v, want ErrReplay", err)
	}
	if _, err := ReplayChain([]Segment{{FirstSeq: 1, BatchID: testBatchID(1)}}, 16, 20); !errors.Is(err, ErrReplay) {
		t.Fatalf("non-root first error = %v, want ErrReplay", err)
	}
	withSecondRoot := []Segment{root, {Root: &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true}, FirstSeq: 1, BatchID: testBatchID(0x60)}}
	if _, err := ReplayChain(withSecondRoot, 16, 20); !errors.Is(err, ErrReplay) {
		t.Fatalf("second root error = %v, want ErrReplay", err)
	}
	for _, tc := range []struct {
		name               string
		bucketDepth, depth uint8
	}{
		{"depth too small", 16, 16},
		{"depth too large", 16, 41},
		{"bucket depth not 16 low", 15, 20},
		{"bucket depth not 16 high", 17, 20},
	} {
		if _, err := ReplayChain([]Segment{root}, tc.bucketDepth, tc.depth); !errors.Is(err, ErrReplay) {
			t.Fatalf("%s: error = %v, want ErrReplay", tc.name, err)
		}
	}
}

// TestReplayMarginSimulation pins the measured restore-margin rates. It is an
// independent balls-in-bins model: the lost tail lands in 1<<16 buckets and a
// restore is unsafe iff some bucket received more than `margin` chunks, because
// its restored counter (prefix+margin) would then sit below an already-issued
// index (prefix+tail).
func TestReplayMarginSimulation(t *testing.T) {
	const trials = 1000

	marginViolations := func(seed int64, n int, margin uint32) int {
		rng := rand.New(rand.NewSource(seed))
		violations := 0
		for k := 0; k < trials; k++ {
			counts := map[uint32]uint32{}
			for i := 0; i < n; i++ {
				var addr [32]byte
				rng.Read(addr[:])
				b := binary.BigEndian.Uint32(addr[:4]) >> 16
				counts[b]++
			}
			for _, tail := range counts {
				prefix := uint32(rng.Intn(1 << 20))
				if prefix+margin < prefix+tail {
					violations++
					break
				}
			}
		}
		return violations
	}

	if v := marginViolations(11, 512, 3); v != 0 {
		t.Fatalf("N=512 margin=3: %d violations, want 0", v)
	}
	if v := marginViolations(22, 8192, 3); v == 0 {
		t.Fatalf("N=8192 margin=3: 0 violations, want at least one")
	}

	for _, tc := range []struct {
		n      int
		margin uint32
	}{
		{512, 2}, {512, 3}, {2048, 3}, {2048, 5}, {8192, 3}, {8192, 5},
	} {
		v := marginViolations(int64(tc.n*100+int(tc.margin)), tc.n, tc.margin)
		t.Logf("N=%d margin=%d violation rate=%.4f (%d/%d)", tc.n, tc.margin, float64(v)/trials, v, trials)
	}
}
