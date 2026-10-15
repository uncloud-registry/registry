package stamper

import "testing"

// TestDefaultMaxSegmentBytesMatchesFullRootSegment pins the exported production
// defaults: the default maximum encoded segment byte count is derived from the
// package's header/entry constants, and a root segment carrying exactly the
// default compact-entry count encodes to exactly that many bytes.
func TestDefaultMaxSegmentBytesMatchesFullRootSegment(t *testing.T) {
	want := int64(segmentHeaderRoot) + int64(DefaultCompactSegmentEntries)*int64(segmentEntrySize)
	if DefaultMaxSegmentBytes != want {
		t.Fatalf("DefaultMaxSegmentBytes = %d, want header+entries*entrySize = %d", DefaultMaxSegmentBytes, want)
	}

	data, err := EncodeSegment(Segment{
		FirstSeq: 1,
		BatchID:  testBatchID(0x5A),
		Root:     &BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries:  make([][32]byte, DefaultCompactSegmentEntries),
	})
	if err != nil {
		t.Fatalf("EncodeSegment full default root: %v", err)
	}
	if int64(len(data)) != DefaultMaxSegmentBytes {
		t.Fatalf("full default root segment = %d bytes, want DefaultMaxSegmentBytes = %d", len(data), DefaultMaxSegmentBytes)
	}
}

// TestNewSnapshotterUsesDefaultCompactSegmentEntries pins that NewSnapshotter
// fills the compact-entry default from the one exported constant.
func TestNewSnapshotterUsesDefaultCompactSegmentEntries(t *testing.T) {
	sn := NewSnapshotter(&Service{}, &MemorySink{}, SnapshotOptions{})
	if sn.opts.CompactSegmentEntries != DefaultCompactSegmentEntries {
		t.Fatalf("CompactSegmentEntries default = %d, want %d", sn.opts.CompactSegmentEntries, DefaultCompactSegmentEntries)
	}
}
