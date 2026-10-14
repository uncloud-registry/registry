package docstore

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/feeds/sequence"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// FeedReader resolves the latest update of a Swarm sequence feed over a
// chunk store, with no Bee node HTTP API. A chunk store is a storage.Getter:
// the sequence finder only ever reads chunks by their content-derived feed
// update address.
var _ resolve.FeedResolver = (*FeedReader)(nil)

// Update is one resolved sequence-feed update: the immutable content reference,
// the exact sequence index it was found at, and the update timestamp carried by
// the legacy payload.
type Update struct {
	Ref       swarm.Address
	Index     uint64
	Timestamp int64
}

// FeedReader reads Swarm sequence feeds over a chunk store.
type FeedReader struct {
	// Store is the chunk source. A storage.Getter is enough: lookups only read
	// chunks (chunkstore.Store satisfies it).
	Store storage.Getter
	// LookupTimeout bounds a single lookup. Zero means no additional deadline;
	// the caller's context is always honoured.
	LookupTimeout time.Duration
}

// Latest resolves the latest update of owner/topic. An absent feed (the
// sequence finder finds no index-0 chunk) is resolve.ErrFeedNotFound; a
// malformed or foreign-owner update chunk is ErrMalformedFeed.
func (r *FeedReader) Latest(ctx context.Context, owner common.Address, topic []byte) (Update, error) {
	if r == nil || r.Store == nil {
		return Update{}, errors.New("docstore: feed reader has no store")
	}
	if r.LookupTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.LookupTimeout)
		defer cancel()
	}

	feed := feeds.New(topic, owner)
	lookup := sequence.NewAsyncFinder(r.Store, feed)
	ch, cur, _, err := lookup.At(ctx, time.Now().Unix(), 0)
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed lookup: %w", err)
	}
	if ch == nil {
		return Update{}, fmt.Errorf("docstore: feed not found: %w", resolve.ErrFeedNotFound)
	}
	if cur == nil {
		return Update{}, fmt.Errorf("docstore: feed lookup returned no index: %w", ErrMalformedFeed)
	}

	// Recompute the SOC address from the chunk's own bytes (recovering the
	// owner from the signature) and require it to equal the requested feed's
	// update address. A store that answers the probe with another feed's chunk
	// is rejected even though the address it was keyed under matches.
	sch, err := soc.FromChunk(ch)
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed update is not a single-owner chunk: %w", ErrMalformedFeed)
	}
	got, err := sch.Address()
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed update address: %w", ErrMalformedFeed)
	}
	want, err := feed.Update(cur).Address()
	if err != nil {
		return Update{}, fmt.Errorf("docstore: expected feed update address: %w", ErrMalformedFeed)
	}
	if !got.Equal(want) {
		return Update{}, fmt.Errorf("docstore: feed update for %s does not belong to the requested feed %s: %w", got, want, ErrFeedOwnerMismatch)
	}

	wrapped, err := feeds.FromChunk(ch)
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed update is not a single-owner chunk: %w", ErrMalformedFeed)
	}
	ts, ref, err := ParsePayload(wrapped)
	if err != nil {
		return Update{}, err
	}

	idxBytes, err := cur.MarshalBinary()
	if err != nil || len(idxBytes) != 8 {
		return Update{}, fmt.Errorf("docstore: feed index is not an 8-byte sequence index: %w", ErrMalformedFeed)
	}
	index := binary.BigEndian.Uint64(idxBytes)

	return Update{Ref: ref, Index: index, Timestamp: ts}, nil
}

// LatestHex is Latest with the canonical lowercase-hex owner (40) and topic
// (64) forms.
func (r *FeedReader) LatestHex(ctx context.Context, ownerHex, topicHex string) (Update, error) {
	if len(ownerHex) != 40 || len(topicHex) != 64 {
		return Update{}, fmt.Errorf("docstore: feed owner/topic must be 40/64 lowercase hex: %w", publish.ErrNotCanonicalFeed)
	}
	if _, _, err := publish.ParseCanonicalFeed("feed://" + ownerHex + "/" + topicHex); err != nil {
		return Update{}, fmt.Errorf("docstore: %w", err)
	}
	owner := common.HexToAddress(ownerHex)
	topic, err := hex.DecodeString(topicHex)
	if err != nil {
		return Update{}, fmt.Errorf("docstore: %w", ErrMalformedFeed)
	}
	return r.Latest(ctx, owner, topic)
}

// ResolveFeed implements resolve.FeedResolver: it parses the canonical
// "feed://<40 lowercase hex owner>/<64 lowercase hex topic>" form, resolves the
// latest update, and returns the reference as lowercase 64-hex. A
// non-canonical feed string fails before any lookup.
func (r *FeedReader) ResolveFeed(ctx context.Context, feed string) (string, error) {
	ownerHex, topicHex, err := publish.ParseCanonicalFeed(feed)
	if err != nil {
		return "", fmt.Errorf("docstore: resolve feed: %w", err)
	}
	owner := common.HexToAddress(ownerHex)
	topic, err := hex.DecodeString(topicHex)
	if err != nil {
		return "", fmt.Errorf("docstore: resolve feed: %w", ErrMalformedFeed)
	}
	upd, err := r.Latest(ctx, owner, topic)
	if err != nil {
		return "", err
	}
	return strings.ToLower(upd.Ref.String()), nil
}
