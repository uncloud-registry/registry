package controlplane

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// recordingSnapshotStore is a recording bounded object seam: it proves the
// exact byte bound the sink applies without performing a real 2 MB network
// write, and can return a chosen reference/error from PutForRegistry.
type recordingSnapshotStore struct {
	putRef   string
	putData  []byte
	putCalls int

	readData  []byte
	readBound int64
	readCalls int
}

func (r *recordingSnapshotStore) PutForRegistry(_ context.Context, _ int64, data []byte, _ string) (string, error) {
	r.putCalls++
	r.putData = append([]byte(nil), data...)
	return r.putRef, nil
}

func (r *recordingSnapshotStore) ReadBounded(_ context.Context, _ string, maxBytes int64) ([]byte, error) {
	r.readCalls++
	r.readBound = maxBytes
	return append([]byte(nil), r.readData...), nil
}

// TestChunkSnapshotSinkPutSegmentEnforcesCapBeforeDecode pins the BLOCKER: the
// effective byte cap is enforced before DecodeSegment. The hostile buffer has a
// valid root header but declares a 4-billion entry count; a sink that decoded
// first would allocate from that declared count (or report the count/length
// mismatch), while the correct sink refuses on the cap first and never reaches
// the codec, with no store reads or writes.
func TestChunkSnapshotSinkPutSegmentEnforcesCapBeforeDecode(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	blob := mustEncodeSegment(t, rootSegment(w.batchID))
	// Overwrite the declared entry count (segmentCountOff = 48) with 4 billion
	// so DecodeSegment would reject it on the count/length mismatch. A sink that
	// decodes first reports that codec error; a sink that enforces the cap first
	// reports the byte-cap rejection and never reaches the codec.
	binary.BigEndian.PutUint32(blob[48:52], 0xFFFFFFFF)
	if len(blob) <= 100 {
		t.Fatalf("hostile blob must exceed the tiny cap, got %d bytes", len(blob))
	}

	s := *w.sink
	s.MaxSegmentBytes = 100

	beforeGets, beforePuts := w.chunks.counts()
	_, err := s.PutSegment(ctx, w.batchID, blob)
	if !errors.Is(err, stamper.ErrBadSegment) {
		t.Fatalf("over-cap err = %v, want ErrBadSegment", err)
	}
	if !strings.Contains(err.Error(), "segment is") {
		t.Fatalf("over-cap err = %v, want the byte-cap rejection", err)
	}
	if strings.Contains(err.Error(), "entry count") {
		t.Fatalf("sink decoded before enforcing the cap: %v", err)
	}
	afterGets, afterPuts := w.chunks.counts()
	if afterGets != beforeGets || afterPuts != beforePuts {
		t.Fatalf("over-cap must have no side effect: gets %d->%d puts %d->%d", beforeGets, afterGets, beforePuts, afterPuts)
	}
}

// TestChunkSnapshotSinkNegativeBoundFailsClosed pins finding 2: a negative
// MaxSegmentBytes is invalid configuration and every method fails closed before
// any read or write. Only zero selects the default.
func TestChunkSnapshotSinkNegativeBoundFailsClosed(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	data := mustEncodeSegment(t, rootSegment(w.batchID))
	ref := swarm.NewAddress(bytes32(0x77))

	s := *w.sink
	s.MaxSegmentBytes = -1

	beforeGets, beforePuts := w.chunks.counts()

	if _, err := s.PutSegment(ctx, w.batchID, data); err == nil {
		t.Fatal("PutSegment must fail closed on a negative bound")
	}
	if _, err := s.ReadSegment(ctx, ref); err == nil {
		t.Fatal("ReadSegment must fail closed on a negative bound")
	}
	if err := s.PublishHead(ctx, w.batchID, ref); err == nil {
		t.Fatal("PublishHead must fail closed on a negative bound")
	}
	if _, _, err := s.ReadHead(ctx, w.batchID); err == nil {
		t.Fatal("ReadHead must fail closed on a negative bound")
	}

	afterGets, afterPuts := w.chunks.counts()
	if afterGets != beforeGets || afterPuts != beforePuts {
		t.Fatalf("negative bound must have no side effect: gets %d->%d puts %d->%d", beforeGets, afterGets, beforePuts, afterPuts)
	}
}

// TestChunkSnapshotSinkRejectsNonCanonicalPutRef pins finding 1 on the
// object-store Put return path: only exactly 64 lowercase hex is accepted, and
// an all-zero reference is never a valid segment ref.
func TestChunkSnapshotSinkRejectsNonCanonicalPutRef(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)
	data := mustEncodeSegment(t, rootSegment(w.batchID))

	lower := strings.Repeat("ab", 32)
	cases := map[string]string{
		"uppercase": strings.ToUpper(lower),
		"zero":      strings.Repeat("0", 64),
	}
	for name, ref := range cases {
		t.Run(name, func(t *testing.T) {
			fake := &recordingSnapshotStore{putRef: ref}
			s := *w.sink
			s.Objects = fake
			addr, err := s.PutSegment(ctx, w.batchID, data)
			if !errors.Is(err, errSnapshotBadRef) {
				t.Fatalf("put ref %q err = %v, want errSnapshotBadRef", ref, err)
			}
			if !addr.Equal(swarm.ZeroAddress) {
				t.Fatalf("put ref %q returned non-zero address %s", ref, addr)
			}
		})
	}
}

// TestChunkSnapshotSinkReadHeadRejectsNonCanonicalRef pins finding 1 on the
// resolved feed-head path: an uppercase or all-zero resolved reference is an
// error, never a successful head.
func TestChunkSnapshotSinkReadHeadRejectsNonCanonicalRef(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	lower := strings.Repeat("ab", 32)
	cases := map[string]string{
		"uppercase": strings.ToUpper(lower),
		"zero":      strings.Repeat("0", 64),
	}
	for name, ref := range cases {
		t.Run(name, func(t *testing.T) {
			s := *w.sink
			s.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
				return ref, nil
			})
			addr, ok, err := s.ReadHead(ctx, w.batchID)
			if err == nil || ok || !addr.Equal(swarm.ZeroAddress) {
				t.Fatalf("resolved ref %q = (%s,%v,%v), want error and no head", ref, addr, ok, err)
			}
			if !errors.Is(err, errSnapshotBadRef) {
				t.Fatalf("resolved ref %q err = %v, want errSnapshotBadRef", ref, err)
			}
		})
	}
}

// TestChunkSnapshotSinkReadHeadErrorPrecedence pins finding 3: a cancellation
// or deadline joined with ErrFeedNotFound must surface as an error preserving
// errors.Is, never as an absent head. Only a conclusive not-found with no
// stronger context/dependency class is (zero,false,nil); ordinary wrapping is
// still supported because the real FeedReader wraps the sentinel.
func TestChunkSnapshotSinkReadHeadErrorPrecedence(t *testing.T) {
	ctx := context.Background()
	w := newSnapshotSinkWorld(t)

	assertError := func(t *testing.T, name string, resolveErr error, want error) {
		t.Helper()
		s := *w.sink
		s.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
			return "", resolveErr
		})
		head, ok, err := s.ReadHead(ctx, w.batchID)
		if err == nil || ok || !head.Equal(swarm.ZeroAddress) {
			t.Fatalf("%s = (%s,%v,%v), want a data-free error and no head", name, head, ok, err)
		}
		if !errors.Is(err, want) {
			t.Fatalf("%s err = %v, want %v discoverable", name, err, want)
		}
		if strings.Contains(err.Error(), "not found") {
			t.Fatalf("%s error leaked raw resolver text: %v", name, err)
		}
	}

	t.Run("ordinary wrapping is absence", func(t *testing.T) {
		s := *w.sink
		s.Resolve = feedResolverFunc(func(context.Context, string) (string, error) {
			return "", fmt.Errorf("resolve feed: %w", resolve.ErrFeedNotFound)
		})
		head, ok, err := s.ReadHead(ctx, w.batchID)
		if err != nil || ok || !head.Equal(swarm.ZeroAddress) {
			t.Fatalf("ordinary wrapped not-found = (%s,%v,%v), want absent", head, ok, err)
		}
	})

	t.Run("cancellation wins over not-found", func(t *testing.T) {
		assertError(t, "joined cancel", errors.Join(resolve.ErrFeedNotFound, context.Canceled), context.Canceled)
	})

	t.Run("deadline wins over not-found", func(t *testing.T) {
		assertError(t, "joined deadline", errors.Join(resolve.ErrFeedNotFound, context.DeadlineExceeded), context.DeadlineExceeded)
	})

	t.Run("dependency class wins over not-found", func(t *testing.T) {
		assertError(t, "joined outcome unknown", errors.Join(resolve.ErrFeedNotFound, docstore.ErrOutcomeUnknown), docstore.ErrOutcomeUnknown)
	})
}
