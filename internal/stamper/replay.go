package stamper

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// ErrReplay is wrapped by every ReplayChain failure.
var ErrReplay = errors.New("stamper: replay failed")

// ReplayChain enforces the same depth range the schema does: depth 17..40 and
// the single Bee bucket depth of 16.
const (
	minReplayDepth    = 17
	maxReplayDepth    = 40
	replayBucketDepth = 16
)

// ReplayRow is one replayed reservation, in chain order. ID is synthesised
// (Delta 3): the first row for an addr carries ID == addr, every later row for
// the same addr carries the deterministic SHA-256 surrogate.
type ReplayRow struct {
	Seq    uint64
	Addr   [32]byte
	ID     [32]byte
	Bucket uint32
	Idx    uint32
}

// ReplayResult is the outcome of replaying a whole chain. Counts has 1<<bucketDepth
// entries and is the next within-bucket index per bucket. LastSeq is the seq of
// the last replayed row, or 0 when the chain held no rows.
type ReplayResult struct {
	Rows    []ReplayRow
	Counts  []uint32
	LastSeq uint64
}

// addSaturating adds b to a, clamping at math.MaxUint32 instead of wrapping.
func addSaturating(a, b uint32) uint32 {
	sum := uint64(a) + uint64(b)
	if sum > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(sum)
}

// replaySurrogate is the deterministic replacement id for a repeated addr:
// SHA-256("uss-restore-v1" || batchID || be64(seq)).
func replaySurrogate(batchID [32]byte, seq uint64) [32]byte {
	h := sha256.New()
	h.Write([]byte("uss-restore-v1"))
	h.Write(batchID[:])
	var seqBuf [8]byte
	binary.BigEndian.PutUint64(seqBuf[:], seq)
	h.Write(seqBuf[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// ReplayChain replays snapshot segments (oldest first) into reservation rows and
// per-bucket counters. It is pure: no database, no sink, no clock. Every failure
// wraps ErrReplay. segs[0] must be the root; a restore segment advances every
// counter by its Advance before its entries are replayed; an entry whose
// within-bucket index would reach the bucket's capacity fails closed rather than
// wrapping or clamping.
func ReplayChain(segs []Segment, bucketDepth, depth uint8) (ReplayResult, error) {
	if len(segs) == 0 {
		return ReplayResult{}, fmt.Errorf("stamper: replay: empty chain: %w", ErrReplay)
	}
	if depth < minReplayDepth || depth > maxReplayDepth {
		return ReplayResult{}, fmt.Errorf("stamper: replay: depth %d out of range [%d, %d]: %w", depth, minReplayDepth, maxReplayDepth, ErrReplay)
	}
	if bucketDepth != replayBucketDepth {
		return ReplayResult{}, fmt.Errorf("stamper: replay: bucket depth %d is not %d: %w", bucketDepth, replayBucketDepth, ErrReplay)
	}
	for i := range segs {
		if i == 0 && segs[i].Root == nil {
			return ReplayResult{}, fmt.Errorf("stamper: replay: oldest segment is not a root: %w", ErrReplay)
		}
		if i > 0 && segs[i].Root != nil {
			return ReplayResult{}, fmt.Errorf("stamper: replay: segment %d carries a root header: %w", i, ErrReplay)
		}
	}

	batchID := segs[0].BatchID
	capacity := uint32(1) << (depth - bucketDepth)
	counts := make([]uint32, 1<<bucketDepth)
	seen := make(map[[32]byte]bool)
	var rows []ReplayRow
	var lastSeq uint64
	var expected uint64 = 1

	for si := range segs {
		seg := &segs[si]
		if seg.FirstSeq != expected {
			return ReplayResult{}, fmt.Errorf("stamper: replay: segment %d first seq %d, want %d: %w", si, seg.FirstSeq, expected, ErrReplay)
		}
		// A restore marker raises every bucket BEFORE the segment's entries, so
		// entries that follow it land above the margin, not below.
		if seg.Restore {
			adv := uint32(seg.Advance)
			for b := range counts {
				counts[b] = addSaturating(counts[b], adv)
			}
		}
		for i := range seg.Entries {
			addr := seg.Entries[i]
			bucket := toBucket(bucketDepth, addr)
			idx := counts[bucket]
			if idx >= capacity {
				return ReplayResult{}, fmt.Errorf("stamper: replay: segment %d entry %d: bucket %d full at index %d (capacity %d): %w", si, i, bucket, idx, capacity, ErrReplay)
			}
			seq := seg.FirstSeq + uint64(i)
			var id [32]byte
			if !seen[addr] {
				id = addr
				seen[addr] = true
			} else {
				id = replaySurrogate(batchID, seq)
			}
			rows = append(rows, ReplayRow{Seq: seq, Addr: addr, ID: id, Bucket: bucket, Idx: idx})
			counts[bucket]++
			lastSeq = seq
		}
		expected += uint64(len(seg.Entries))
	}
	return ReplayResult{Rows: rows, Counts: counts, LastSeq: lastSeq}, nil
}
