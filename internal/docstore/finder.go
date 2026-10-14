package docstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// seqIndex is the sequence feed index: an 8-byte big-endian uint64, byte for
// byte the encoding of Bee's unexported sequence.index. The reader defines its
// own copy because it owns the lookup instead of delegating to Bee's finder.
type seqIndex uint64

func (i seqIndex) MarshalBinary() ([]byte, error) {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(i))
	return b, nil
}

func (i seqIndex) Next(_ int64, _ uint64) feeds.Index { return i + 1 }

func (i seqIndex) String() string { return strconv.FormatUint(uint64(i), 10) }

var _ feeds.Index = seqIndex(0)

// maxGallopLevel bounds the exponential probe so a store that answers every
// address with a chunk cannot make the lookup run without end.
const maxGallopLevel = 62

// maxPrefixAdvance bounds requirePrefix. In a consistent feed the search ends on
// the last present index, so k+1 is absent and the loop does not advance at
// all; more than a few steps means the store contradicted itself.
const maxPrefixAdvance = 8

// feedFinder is a reader-owned sequence lookup. Unlike Bee's
// sequence.NewAsyncFinder it treats every probe outcome honestly:
//
//   - storage.ErrNotFound is the ONLY evidence that an index is absent;
//   - any other error (network failure, context cancellation, LookupTimeout,
//     a slow/erroring gateway) is propagated to the caller and never silently
//     reinterpreted as "not found".
//
// The feed is a gap-free sequence written by a single writer, so the latest
// update is the last index of the sequence: 0..k present, k+1 absent.
// A gap is outside the contract (a single writer never skips an index). The
// lookup then stops at a missing index that its probes land on, but it does not
// scan linearly, so a gap that the exponential probes jump over (for example
// 5 missing while 7 is present) can yield a later index than Bee's synchronous
// sequence.NewFinder would. Callers must treat a gap as corruption.
type feedFinder struct {
	getter storage.Getter
	feed   *feeds.Feed
}

func newFeedFinder(getter storage.Getter, feed *feeds.Feed) *feedFinder {
	return &feedFinder{getter: getter, feed: feed}
}

// probe fetches the update at sequence index i by its content-derived address.
// It returns the store's error verbatim: callers must decide what ErrNotFound
// means; every other error aborts the lookup.
func (f *feedFinder) probe(ctx context.Context, i uint64) (swarm.Chunk, error) {
	addr, err := f.feed.Update(seqIndex(i)).Address()
	if err != nil {
		return nil, fmt.Errorf("docstore: feed update address: %w", err)
	}
	return f.getter.Get(ctx, addr)
}

// latest returns the chunk and index of the last update of the contiguous
// prefix. A missing index 0 is resolve.ErrFeedNotFound; every other probe error
// is returned wrapped so errors.Is(context.DeadlineExceeded/Canceled) and the
// store's own error still match.
func (f *feedFinder) latest(ctx context.Context) (swarm.Chunk, uint64, error) {
	chunk, err := f.probe(ctx, 0)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, 0, fmt.Errorf("docstore: feed not found: %w", resolve.ErrFeedNotFound)
		}
		return nil, 0, fmt.Errorf("docstore: feed lookup: %w", err)
	}
	lo, loChunk := uint64(0), chunk

	// Gallop: probe 1, 3, 7, 15, ... (2^level - 1) while present. The first
	// missing power of two minus one brackets the end of the prefix.
	for level := 1; level <= maxGallopLevel; level++ {
		idx := (uint64(1) << level) - 1
		ch, err := f.probe(ctx, idx)
		if err != nil {
			if !errors.Is(err, storage.ErrNotFound) {
				return nil, 0, fmt.Errorf("docstore: feed lookup: %w", err)
			}
			k, kChunk, err := f.search(ctx, lo, idx, loChunk)
			if err != nil {
				return nil, 0, err
			}
			return f.requirePrefix(ctx, k, kChunk)
		}
		lo, loChunk = idx, ch
	}
	return nil, 0, fmt.Errorf("docstore: sequence feed exceeds %d updates: %w", uint64(1)<<maxGallopLevel, ErrMalformedFeed)
}

// search returns the largest present index in the bracket (lo, hi) given lo is
// present and hi is missing (both already probed). Every probe error other than
// ErrNotFound aborts.
func (f *feedFinder) search(ctx context.Context, lo, hi uint64, loChunk swarm.Chunk) (uint64, swarm.Chunk, error) {
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2
		ch, err := f.probe(ctx, mid)
		if err != nil {
			if !errors.Is(err, storage.ErrNotFound) {
				return 0, nil, fmt.Errorf("docstore: feed lookup: %w", err)
			}
			hi = mid
			continue
		}
		lo, loChunk = mid, ch
	}
	return lo, loChunk, nil
}

// requirePrefix double-checks the end of the search: k is present and k+1 is
// absent. In a consistent feed k+1 is absent at once. A present k+1 means the
// store contradicted itself between probes (or the feed has a gap the search
// stepped over); the lookup advances at most maxPrefixAdvance steps and then
// fails with ErrMalformedFeed instead of walking on without a bound.
func (f *feedFinder) requirePrefix(ctx context.Context, k uint64, kChunk swarm.Chunk) (swarm.Chunk, uint64, error) {
	for advanced := 0; ; advanced++ {
		if advanced > maxPrefixAdvance {
			return nil, 0, fmt.Errorf("docstore: feed store contradicts itself (index %d present after the search ended): %w", k, ErrMalformedFeed)
		}
		ch, err := f.probe(ctx, k+1)
		if err != nil {
			if errors.Is(err, storage.ErrNotFound) {
				return kChunk, k, nil
			}
			return nil, 0, fmt.Errorf("docstore: feed lookup: %w", err)
		}
		k, kChunk = k+1, ch
	}
}
