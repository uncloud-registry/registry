package docstore

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/feeds"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// FeedReader resolves the latest update of a Swarm sequence feed over a
// chunk store, with no Bee node HTTP API. A chunk store is a storage.Getter:
// the lookup only ever reads chunks by their content-derived feed update
// address.
//
// FeedReader authenticates values, not freshness. A gateway can withhold newer
// updates (rollback) or answer not-found for a feed that exists; callers must
// not treat ErrFeedNotFound as proof of absence for a create-only write.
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
// index-0 probe is storage.ErrNotFound) is resolve.ErrFeedNotFound; every other
// probe error — network failure, cancelled context, LookupTimeout, a slow
// gateway — is returned, wrapped, so errors.Is still matches the underlying
// cause. A probe error is never reported as an older update. A malformed or
// foreign-owner update chunk is ErrMalformedFeed.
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
	ch, index, err := newFeedFinder(r.Store, feed).latest(ctx)
	if err != nil {
		return Update{}, err
	}

	// Verify the FINAL chunk exactly: recompute the SOC address from the
	// chunk's own bytes (recovering the owner from the signature) and require
	// it to equal the requested feed's update address. A store that answers the
	// probe with another feed's chunk is rejected even though the address it
	// was keyed under matches. Probes during galloping only test existence.
	sch, err := soc.FromChunk(ch)
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed update is not a single-owner chunk: %w", ErrMalformedFeed)
	}
	got, err := sch.Address()
	if err != nil {
		return Update{}, fmt.Errorf("docstore: feed update address: %w", ErrMalformedFeed)
	}
	want, err := feed.Update(seqIndex(index)).Address()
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

	return Update{Ref: ref, Index: index, Timestamp: ts}, nil
}

// LatestHex is Latest with the canonical lowercase-hex owner (40) and topic
// (64) forms.
func (r *FeedReader) LatestHex(ctx context.Context, ownerHex, topicHex string) (Update, error) {
	if _, _, err := parseCanonicalFeed("feed://" + ownerHex + "/" + topicHex); err != nil {
		return Update{}, fmt.Errorf("docstore: feed owner/topic must be 40/64 lowercase hex: %w", ErrNotCanonicalFeed)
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
	ownerHex, topicHex, err := parseCanonicalFeed(feed)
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
