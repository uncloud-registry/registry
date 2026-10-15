package controlplane

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// TestChunkSnapshotSinkDefaultSegmentBound pins finding 4 at the sink: the
// exported default accepts and round-trips a real full-size (65,536-entry)
// segment, and rejects one byte above the default on the cap before any decode
// or write. A recording bounded object seam proves the exact bound without a
// repeated expensive network write.
func TestChunkSnapshotSinkDefaultSegmentBound(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	full := mustEncodeSegment(t, stamper.Segment{
		FirstSeq: 1, BatchID: w.batchID,
		Root:    &stamper.BatchParams{Depth: 20, BucketDepth: 16, Immutable: true},
		Entries: make([][32]byte, stamper.DefaultCompactSegmentEntries),
	})
	if int64(len(full)) != stamper.DefaultMaxSegmentBytes {
		t.Fatalf("full default segment = %d bytes, want exported %d", len(full), stamper.DefaultMaxSegmentBytes)
	}

	fake := &recordingSnapshotStore{putRef: strings.Repeat("cd", 32), readData: full}
	s := *w.sink
	s.Objects = fake

	addr, err := s.PutSegment(ctx, w.batchID, full)
	if err != nil {
		t.Fatalf("default bound must accept the full segment: %v", err)
	}
	if fake.putCalls != 1 {
		t.Fatalf("full segment put calls = %d, want 1", fake.putCalls)
	}
	if int64(len(fake.putData)) != stamper.DefaultMaxSegmentBytes {
		t.Fatalf("recorded put = %d bytes, want %d", len(fake.putData), stamper.DefaultMaxSegmentBytes)
	}

	got, err := s.ReadSegment(ctx, addr)
	if err != nil {
		t.Fatalf("round-trip read: %v", err)
	}
	if !bytes.Equal(got, full) {
		t.Fatalf("round-trip read = %d bytes, want %d", len(got), len(full))
	}
	if fake.readCalls != 1 {
		t.Fatalf("full segment read calls = %d, want 1", fake.readCalls)
	}
	if fake.readBound != stamper.DefaultMaxSegmentBytes {
		t.Fatalf("read bound = %d, want %d", fake.readBound, stamper.DefaultMaxSegmentBytes)
	}

	// One byte above the default: refused on the cap, before any codec or
	// object-store access. Break the magic so a decode-first sink reports a
	// codec error instead.
	over := make([]byte, len(full)+1)
	copy(over, full)
	over[0] = 'X'
	before := fake.putCalls
	if _, err := s.PutSegment(ctx, w.batchID, over); !errors.Is(err, stamper.ErrBadSegment) {
		t.Fatalf("one byte above err = %v, want ErrBadSegment", err)
	} else if !strings.Contains(err.Error(), "segment is") || strings.Contains(err.Error(), "magic") {
		t.Fatalf("one byte above must be rejected by the cap first: %v", err)
	}
	if fake.putCalls != before {
		t.Fatalf("one byte above must not reach the object store: puts %d->%d", before, fake.putCalls)
	}
}
