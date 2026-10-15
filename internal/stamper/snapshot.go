package stamper

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Snapshot segment sentinels. Decode and chain-walk failures wrap ErrBadSegment
// or ErrChainBroken; a missing ref wraps ErrSegmentNotFound.
var (
	ErrBadSegment      = errors.New("stamper: bad snapshot segment")
	ErrChainBroken     = errors.New("stamper: snapshot chain broken")
	ErrSegmentNotFound = errors.New("stamper: snapshot segment not found")
)

// BatchParams are the parameters a root segment carries so a chain can be
// validated against the batch record without a database read.
type BatchParams struct {
	Depth       uint8
	BucketDepth uint8
	Immutable   bool
}

// Segment is one snapshot segment: a run of reservation addresses in order, plus
// the reference of the previous (older) segment. A root segment carries the
// batch parameters and has a zero Previous. A restore marker carries no entries
// and records how far every bucket counter moved.
type Segment struct {
	Previous [32]byte
	FirstSeq uint64
	Advance  uint16
	Restore  bool
	BatchID  [32]byte
	Root     *BatchParams
	Entries  [][32]byte
}

// SegmentSink stores snapshot segments and the per-batch head reference. Phase 3
// implements it over Bee's Split and the feed updater; MemorySink is the test
// double.
type SegmentSink interface {
	PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error)
	PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error
	ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error)
	ReadSegment(ctx context.Context, ref swarm.Address) ([]byte, error)
}

const (
	segmentMagic   = "USS1"
	segmentVersion = 1

	segmentFlagRoot    = 1 << 0
	segmentFlagRestore = 1 << 1
	segmentKnownFlags  = segmentFlagRoot | segmentFlagRestore

	segmentHeaderNonRoot = 86
	segmentHeaderRoot    = 89

	segmentMagicOff     = 0
	segmentVersionOff   = 4
	segmentFlagsOff     = 5
	segmentReservedOff  = 6
	segmentPreviousOff  = 8
	segmentFirstSeqOff  = 40
	segmentCountOff     = 48
	segmentAdvanceOff   = 52
	segmentBatchIDOff   = 54
	segmentRootParamOff = 86

	// segmentEntrySize is the size of one address in a segment.
	segmentEntrySize = 32

	// defaultMaxSegments bounds a chain walk when the caller passes a
	// non-positive limit.
	defaultMaxSegments = 4096

	// DefaultCompactSegmentEntries is the production default entry count a
	// compaction segment merges and the entry count of the LARGEST segment the
	// snapshotter writes. NewSnapshotter fills
	// SnapshotOptions.CompactSegmentEntries from this one constant.
	DefaultCompactSegmentEntries = 65536
)

// DefaultMaxSegmentBytes is the largest encoded snapshot segment the production
// default writer can emit: one root header plus the default compact entry count
// at the fixed entry size. It is DERIVED from the segment layout constants, so
// a consumer's read bound can never drift from the wire format. It is exported
// (int64) for the bounded segment readers.
const DefaultMaxSegmentBytes = int64(segmentHeaderRoot) + int64(DefaultCompactSegmentEntries)*int64(segmentEntrySize)

// badSegment builds an ErrBadSegment-wrapping error without ever including
// segment bytes.
func badSegment(format string, args ...any) error {
	return fmt.Errorf("stamper: segment: %s: %w", fmt.Sprintf(format, args...), ErrBadSegment)
}

// validateSegment enforces the layout rules shared by the encoder and decoder.
// count is the declared/actual entry count; s.Entries is not consulted. It is
// uint64 so a hostile 32-bit declared count never narrows or wraps before the
// checks below.
func validateSegment(s Segment, count uint64) error {
	if s.FirstSeq == 0 {
		return badSegment("first seq is zero")
	}
	root := s.Root != nil
	previousZero := s.Previous == [32]byte{}
	if root && !previousZero {
		return badSegment("root segment has a non-zero previous")
	}
	if !root && previousZero {
		return badSegment("non-root segment has a zero previous")
	}
	if s.Advance != 0 && !s.Restore {
		return badSegment("advance set without the restore flag")
	}
	if s.Restore && s.Advance == 0 {
		return badSegment("restore flag set with a zero advance")
	}
	if s.Restore && root {
		return badSegment("restore marker with the root flag: a marker needs a predecessor")
	}
	if s.Restore && count != 0 {
		return badSegment("restore marker carries %d entries", count)
	}
	if root {
		if s.Root.Depth < 17 || s.Root.Depth > 40 {
			return badSegment("depth %d out of range", s.Root.Depth)
		}
		if s.Root.BucketDepth != 16 {
			return badSegment("bucket depth %d is not 16", s.Root.BucketDepth)
		}
	}
	return nil
}

// EncodeSegment serialises a segment in the layout documented in the plan: all
// integers big-endian. It validates the same rules the decoder enforces.
func EncodeSegment(s Segment) ([]byte, error) {
	count := len(s.Entries)
	if err := validateSegment(s, uint64(count)); err != nil {
		return nil, err
	}
	root := s.Root != nil
	header := segmentHeaderNonRoot
	if root {
		header = segmentHeaderRoot
	}
	out := make([]byte, header+count*segmentEntrySize)
	copy(out[segmentMagicOff:], segmentMagic)
	out[segmentVersionOff] = segmentVersion
	var flags byte
	if root {
		flags |= segmentFlagRoot
	}
	if s.Restore {
		flags |= segmentFlagRestore
	}
	out[segmentFlagsOff] = flags
	copy(out[segmentPreviousOff:], s.Previous[:])
	binary.BigEndian.PutUint64(out[segmentFirstSeqOff:], s.FirstSeq)
	binary.BigEndian.PutUint32(out[segmentCountOff:], uint32(count))
	binary.BigEndian.PutUint16(out[segmentAdvanceOff:], s.Advance)
	copy(out[segmentBatchIDOff:], s.BatchID[:])
	if root {
		out[segmentRootParamOff] = s.Root.Depth
		out[segmentRootParamOff+1] = s.Root.BucketDepth
		if s.Root.Immutable {
			out[segmentRootParamOff+2] = 1
		}
	}
	off := header
	for i := range s.Entries {
		copy(out[off:], s.Entries[i][:])
		off += segmentEntrySize
	}
	return out, nil
}

// DecodeSegment parses a segment and checks it belongs to batchID. It never
// allocates from the declared entry count before verifying the buffer length,
// and never panics on any input.
func DecodeSegment(data []byte, batchID [32]byte) (Segment, error) {
	if len(data) < segmentHeaderNonRoot {
		return Segment{}, badSegment("length %d is below the header", len(data))
	}
	if string(data[segmentMagicOff:segmentMagicOff+len(segmentMagic)]) != segmentMagic {
		return Segment{}, badSegment("wrong magic")
	}
	if data[segmentVersionOff] != segmentVersion {
		return Segment{}, badSegment("wrong version %d", data[segmentVersionOff])
	}
	flags := data[segmentFlagsOff]
	if flags&^byte(segmentKnownFlags) != 0 {
		return Segment{}, badSegment("unknown flag bits 0x%02x", flags)
	}
	if data[segmentReservedOff] != 0 || data[segmentReservedOff+1] != 0 {
		return Segment{}, badSegment("reserved bytes are non-zero")
	}
	root := flags&segmentFlagRoot != 0
	restore := flags&segmentFlagRestore != 0

	header := segmentHeaderNonRoot
	if root {
		header = segmentHeaderRoot
	}
	if len(data) < header {
		return Segment{}, badSegment("length %d is below the root header", len(data))
	}

	count := binary.BigEndian.Uint32(data[segmentCountOff : segmentCountOff+4])
	expected := uint64(header) + uint64(count)*segmentEntrySize
	if uint64(len(data)) != expected {
		return Segment{}, badSegment("length %d does not match entry count %d", len(data), count)
	}

	var s Segment
	copy(s.Previous[:], data[segmentPreviousOff:segmentPreviousOff+32])
	s.FirstSeq = binary.BigEndian.Uint64(data[segmentFirstSeqOff : segmentFirstSeqOff+8])
	s.Advance = binary.BigEndian.Uint16(data[segmentAdvanceOff : segmentAdvanceOff+2])
	s.Restore = restore
	copy(s.BatchID[:], data[segmentBatchIDOff:segmentBatchIDOff+32])
	if root {
		immutable := data[segmentRootParamOff+2]
		if immutable > 1 {
			return Segment{}, badSegment("immutable byte %d is not 0 or 1", immutable)
		}
		s.Root = &BatchParams{
			Depth:       data[segmentRootParamOff],
			BucketDepth: data[segmentRootParamOff+1],
			Immutable:   immutable == 1,
		}
	}
	if s.BatchID != batchID {
		return Segment{}, badSegment("batch id mismatch")
	}
	if err := validateSegment(s, uint64(count)); err != nil {
		return Segment{}, err
	}

	if count > 0 {
		s.Entries = make([][32]byte, count)
		off := header
		for i := range s.Entries {
			copy(s.Entries[i][:], data[off:off+segmentEntrySize])
			off += segmentEntrySize
		}
	}
	return s, nil
}

// WalkChain reads the segment chain for batchID from head (newest) back to the
// root (oldest) and returns the segments OLDEST FIRST. It verifies that every
// segment decodes for batchID, that the walk ends at a root, that no reference
// is revisited, that the hop count stays within maxSegments, and that the
// segments are contiguous (each FirstSeq equals the predecessor's
// FirstSeq + entry count). A non-positive maxSegments means defaultMaxSegments.
// Total entries are capped at the batch's slot count (1<<depth, from the root)
// and at maxEntries when that is non-zero, so a hostile sink cannot make the
// walk retain unbounded memory; the caller (restore) supplies a practical limit.
func WalkChain(ctx context.Context, sink SegmentSink, batchID [32]byte, head swarm.Address, maxSegments int, maxEntries uint64) ([]Segment, error) {
	if maxSegments <= 0 {
		maxSegments = defaultMaxSegments
	}
	visited := make(map[string]struct{})
	ref := head
	segments := make([]Segment, 0, 8)
	var newestFirst, total uint64
	for len(segments) < maxSegments {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("stamper: walk chain: %w", err)
		}
		key := string(ref.Bytes())
		if _, seen := visited[key]; seen {
			return nil, fmt.Errorf("stamper: walk chain: reference %s revisited (loop): %w", ref, ErrChainBroken)
		}
		visited[key] = struct{}{}

		data, err := sink.ReadSegment(ctx, ref)
		if err != nil {
			return nil, fmt.Errorf("stamper: walk chain: read %s: %w", ref, err)
		}
		seg, err := DecodeSegment(data, batchID)
		if err != nil {
			return nil, fmt.Errorf("stamper: walk chain: segment %s: %w", ref, err)
		}
		if len(segments) > 0 && newestFirst != seg.FirstSeq+uint64(len(seg.Entries)) {
			return nil, fmt.Errorf("stamper: walk chain: contiguity break at %s: %w", ref, ErrChainBroken)
		}
		total += uint64(len(seg.Entries))
		if maxEntries != 0 && total > maxEntries {
			return nil, fmt.Errorf("stamper: walk chain: more than %d entries: %w", maxEntries, ErrChainBroken)
		}
		segments = append(segments, seg)
		if seg.Previous == ([32]byte{}) {
			// The oldest segment must start the log, or earlier entries are
			// missing and replayed indexes would be wrong.
			if seg.Root != nil && total > uint64(1)<<seg.Root.Depth {
				return nil, fmt.Errorf("stamper: walk chain: %d entries exceed the batch's %d slots: %w", total, uint64(1)<<seg.Root.Depth, ErrChainBroken)
			}
			if seg.FirstSeq != 1 {
				return nil, fmt.Errorf("stamper: walk chain: root %s starts at seq %d, not 1: %w", ref, seg.FirstSeq, ErrChainBroken)
			}
			for i, j := 0, len(segments)-1; i < j; i, j = i+1, j-1 {
				segments[i], segments[j] = segments[j], segments[i]
			}
			return segments, nil
		}
		newestFirst = seg.FirstSeq
		ref = swarm.NewAddress(seg.Previous[:])
	}
	return nil, fmt.Errorf("stamper: walk chain: exceeds %d segments without a root: %w", maxSegments, ErrChainBroken)
}

// MemorySink is an in-memory SegmentSink for tests. It is safe for concurrent
// use.
type MemorySink struct {
	mu       sync.Mutex
	segments map[string][]byte
	heads    map[string]swarm.Address

	// BeforePut, when set, runs first in PutSegment; a non-nil error aborts the
	// put and is returned.
	BeforePut func(ctx context.Context) error
	// BeforePublish, when set, runs first in PublishHead; a non-nil error aborts
	// the publish and is returned.
	BeforePublish func(ctx context.Context) error
}

// PutSegment stores data under its sha256 reference.
func (m *MemorySink) PutSegment(ctx context.Context, batchID [32]byte, data []byte) (swarm.Address, error) {
	if m.BeforePut != nil {
		if err := m.BeforePut(ctx); err != nil {
			return swarm.ZeroAddress, err
		}
	}
	sum := sha256.Sum256(data)
	ref := swarm.NewAddress(sum[:])
	cp := make([]byte, len(data))
	copy(cp, data)
	m.mu.Lock()
	if m.segments == nil {
		m.segments = make(map[string][]byte)
	}
	m.segments[string(ref.Bytes())] = cp
	m.mu.Unlock()
	return ref, nil
}

// PublishHead stores ref as the head for batchID.
func (m *MemorySink) PublishHead(ctx context.Context, batchID [32]byte, ref swarm.Address) error {
	if m.BeforePublish != nil {
		if err := m.BeforePublish(ctx); err != nil {
			return err
		}
	}
	m.mu.Lock()
	if m.heads == nil {
		m.heads = make(map[string]swarm.Address)
	}
	m.heads[string(batchID[:])] = swarm.NewAddress(append([]byte(nil), ref.Bytes()...))
	m.mu.Unlock()
	return nil
}

// ReadHead returns the head for batchID, or (zero, false, nil) when none.
func (m *MemorySink) ReadHead(_ context.Context, batchID [32]byte) (swarm.Address, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ref, ok := m.heads[string(batchID[:])]
	if !ok {
		return swarm.ZeroAddress, false, nil
	}
	return swarm.NewAddress(append([]byte(nil), ref.Bytes()...)), true, nil
}

// ReadSegment returns the stored segment, or an error wrapping
// ErrSegmentNotFound for an unknown reference.
func (m *MemorySink) ReadSegment(_ context.Context, ref swarm.Address) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.segments[string(ref.Bytes())]
	if !ok {
		return nil, fmt.Errorf("stamper: memory sink: segment %s: %w", ref, ErrSegmentNotFound)
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return cp, nil
}
