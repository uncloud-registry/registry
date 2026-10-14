package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/ethereum/go-ethereum/common"

	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	registryswarm "github.com/uncloud-registry/registry/internal/swarm"
)

// BootstrapFeedUpdater adapts a ChunkRegistryFeedUpdater for callers (the
// Publisher and the Reconciler) that always pass createOnly=false because they
// do not track per-feed create eligibility themselves. The control plane's
// durable feed_created record does.
//
//   - createOnly=true is delegated unchanged: the inner updater owns the
//     strict create-only contract.
//   - createOnly=false with a DONE record is a normal advance (delegated with
//     createOnly=false).
//   - createOnly=false with no record or a PENDING record is a first publish:
//     delegated with createOnly=true. This is the pre-3.5b1 reconciliation bug
//     fix — a non-create update is refused without a done record, so new
//     registries would otherwise stay provisioning forever.
//
// KNOWN LIMIT: a feed with no record is only ever created by this control
// plane, which happens for new registries only. A registry whose feed already
// existed before its feed_created record can never be adopted by create-only
// (the create reports ErrFeedAlreadyExists); such a registry must be recreated.
type BootstrapFeedUpdater struct {
	Inner *ChunkRegistryFeedUpdater
	Store *Store
}

var _ RegistryFeedUpdater = (*BootstrapFeedUpdater)(nil)

// UpdateRegistryFeed implements RegistryFeedUpdater with bootstrap semantics.
// A create-only request is delegated as is. Otherwise the durable record picks
// between a first-publish create and a normal advance, and a create that loses
// to an already-committed create (the record is done and the head carries the
// same ref) is treated as success.
func (b *BootstrapFeedUpdater) UpdateRegistryFeed(ctx context.Context, registry Registry, feed string, ref string, batchID string, createOnly bool) error {
	if b == nil || b.Inner == nil || b.Store == nil {
		return errors.New("bootstrap feed updater is not configured")
	}
	if createOnly {
		return b.Inner.UpdateRegistryFeed(ctx, registry, feed, ref, batchID, true)
	}

	ownerHex, topicHex, err := publish.ParseCanonicalFeed(feed)
	if err != nil {
		// Preserve the inner updater's own data-free validation error.
		return b.Inner.UpdateRegistryFeed(ctx, registry, feed, ref, batchID, false)
	}

	state, _, found, err := b.Store.FeedCreated(ctx, registry.ID, topicHex)
	if err != nil {
		return dataFree("read create record", err)
	}
	if found && state == FeedCreateDone {
		// A normal advance on a feed this control plane already created.
		return b.Inner.UpdateRegistryFeed(ctx, registry, feed, ref, batchID, false)
	}

	// No record or a pending record: this is the feed's FIRST publish, so it
	// must be create-only.
	createErr := b.Inner.UpdateRegistryFeed(ctx, registry, feed, ref, batchID, true)
	if createErr == nil {
		return nil
	}
	if errors.Is(createErr, registryswarm.ErrFeedAlreadyExists) {
		// A concurrent writer (e.g. a reconciler retry) may have committed the
		// create between our record read and the inner call. If the record is
		// now done AND the head carries exactly this ref, the publish is
		// already complete: success, no extra write.
		state, _, found, rerr := b.Store.FeedCreated(ctx, registry.ID, topicHex)
		if rerr == nil && found && state == FeedCreateDone && b.headMatches(ctx, ownerHex, topicHex, ref) {
			return nil
		}
	}
	return createErr
}

// headMatches reports whether the feed's current head carries ref. It uses the
// inner updater's Reader, or builds one from its chunk store, so the read uses
// the same verified chunk source the inner updater writes to.
func (b *BootstrapFeedUpdater) headMatches(ctx context.Context, ownerHex, topicHex, ref string) bool {
	reader := b.Inner.Reader
	if reader == nil {
		reader = &docstore.FeedReader{Store: b.Inner.Chunks}
	}
	topic, err := hex.DecodeString(topicHex)
	if err != nil {
		return false
	}
	upd, err := reader.Latest(ctx, common.HexToAddress(ownerHex), topic)
	if err != nil {
		return false
	}
	return strings.EqualFold(upd.Ref.String(), ref)
}
