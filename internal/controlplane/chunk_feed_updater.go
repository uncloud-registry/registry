package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/crypto"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
	registryswarm "github.com/uncloud-registry/registry/internal/swarm"
)

// ChunkRegistryFeedUpdater implements RegistryFeedUpdater over the chunk
// network: it signs a Swarm sequence-feed update with the registry's
// feed-owner key (decrypted transiently through Keys.WithDecryptedFeedKey),
// stamps it in process with Stamps, and stores it through Chunks. No Bee node
// API is called.
//
// It is the control-plane half of the guarantees the docstore FeedWriter
// requires:
//
//   - a durable "feed created" record (migration 21) is the ONLY source of
//     create eligibility. A create-only update against a feed this control
//     plane already created is refused from that record, even when the
//     gateway hides the head, with zero chunk reads and zero chunk writes. A
//     non-create update requires the record to be done;
//   - writers of one feed are serialised in process by a keyed mutex on
//     (registry.ID, feed). Cross-process exclusion rests on the single
//     control-plane process per database plus the FeedSigner's durable claim;
//   - an ambiguous put (docstore.ErrOutcomeUnknown) is returned wrapped and
//     never retried internally; the pending record is left for the caller to
//     reconcile by re-calling (the pending branch reads the feed) or by
//     reading it.
//
// Every validation runs BEFORE any key or chunk access, and every returned
// error is data-free: no key bytes, references, batch ids, or gateway URLs.
type ChunkRegistryFeedUpdater struct {
	// Keys is the only way the feed-owner signing key is obtained; it must be
	// a FeedKeyDecryptor. The key is never retained, logged, or stringified.
	Keys FeedKeyDecryptor
	// Store carries the durable feed_created record.
	Store *Store
	// Chunks is the Get+Put chunk store the update is written to and read
	// back from.
	Chunks chunkstore.Store
	// Stamps stamps each update chunk in process.
	Stamps *stamper.Service
	// Reader resolves the current head. When nil it is built from Chunks.
	Reader *docstore.FeedReader

	mu    sync.Mutex
	locks map[string]*feedLock
}

var _ RegistryFeedUpdater = (*ChunkRegistryFeedUpdater)(nil)

// feedLock is one keyed writer lock with a reference count so the map entry can
// be reclaimed once no writer holds it.
type feedLock struct {
	mu   sync.Mutex
	refs int
}

// UpdateRegistryFeed validates the request, then creates or advances the feed
// per the semantics documented on ChunkRegistryFeedUpdater.
func (u *ChunkRegistryFeedUpdater) UpdateRegistryFeed(ctx context.Context, registry Registry, feed string, ref string, batchID string, createOnly bool) error {
	// 1. Validate EVERYTHING before any key or chunk access. The error is
	// data-free.
	if u == nil || u.Store == nil || u.Keys == nil || u.Chunks == nil || u.Stamps == nil {
		return errors.New("chunk feed updater is not configured")
	}
	ownerHex, topicHex, err := publish.ParseCanonicalFeed(feed)
	if err != nil {
		return fmt.Errorf("chunk feed updater: %w", err)
	}
	refLower, err := normalizeFeedRef(ref)
	if err != nil {
		return err
	}
	batch, err := parseFeedBatchID(batchID)
	if err != nil {
		return err
	}
	if spec.NormalizeOwner(ownerHex) != spec.NormalizeOwner(registry.FeedOwnerAddress) {
		return errors.New("chunk feed updater: feed owner does not match the registry feed-owner address")
	}
	topicBytes, err := hex.DecodeString(topicHex)
	if err != nil {
		return errors.New("chunk feed updater: topic is not valid hex")
	}

	reader := u.Reader
	if reader == nil {
		reader = &docstore.FeedReader{Store: u.Chunks}
	}
	ownerAddr := common.HexToAddress(ownerHex)

	// 2. One writer per (registry, feed) for the whole call.
	unlock := u.lockFeed(registry.ID, topicHex)
	defer unlock()

	if createOnly {
		return u.createOnly(ctx, registry, reader, ownerAddr, topicBytes, topicHex, feed, refLower, batch)
	}
	return u.regular(ctx, registry, reader, feed, refLower, topicHex, batch)
}

// createOnly implements the create-only contract (rule a).
func (u *ChunkRegistryFeedUpdater) createOnly(ctx context.Context, registry Registry, reader *docstore.FeedReader, owner common.Address, topicBytes []byte, topicHex, feed, ref string, batch [32]byte) error {
	state, _, found, err := u.Store.FeedCreated(ctx, registry.ID, topicHex)
	if err != nil {
		return fmt.Errorf("chunk feed updater: read create record: %w", err)
	}
	if found && state == FeedCreateDone {
		// Refused by the RECORD alone: zero chunk reads, zero chunk writes.
		return fmt.Errorf("create-only feed update: %w", registryswarm.ErrFeedAlreadyExists)
	}
	if found {
		// A pending row from an earlier ambiguous attempt. Reconcile against
		// the network before any put.
		upd, rerr := reader.Latest(ctx, owner, topicBytes)
		switch {
		case rerr == nil:
			if upd.Index == 0 && upd.Ref.String() == ref {
				return u.Store.CompleteFeedCreate(ctx, registry.ID, topicHex)
			}
			// The feed exists at another reference (or has advanced past
			// index 0). Record it and refuse without overwriting.
			if cerr := u.Store.CompleteFeedCreate(ctx, registry.ID, topicHex); cerr != nil {
				return fmt.Errorf("chunk feed updater: complete create record: %w", cerr)
			}
			return fmt.Errorf("create-only feed update: %w", registryswarm.ErrFeedAlreadyExists)
		case errors.Is(rerr, resolve.ErrFeedNotFound):
			// Absent: retry the create below.
		default:
			return fmt.Errorf("chunk feed updater: lookup feed: %w", rerr)
		}
	} else if _, err := u.Store.BeginFeedCreate(ctx, registry.ID, topicHex, ref); err != nil {
		return fmt.Errorf("chunk feed updater: begin create record: %w", err)
	}

	werr := u.withWriter(ctx, registry, reader, batch, func(w *docstore.FeedWriter) error {
		return w.Update(ctx, docstore.FeedUpdate{Feed: feed, Ref: ref, CreateOnly: true})
	})
	if werr == nil {
		return u.Store.CompleteFeedCreate(ctx, registry.ID, topicHex)
	}
	if errors.Is(werr, docstore.ErrFeedAlreadyExists) {
		// The writer proved the feed exists. Mark the record done, then return
		// the stable contract sentinel; an index-0 match with our reference is
		// the idempotent success of a create that already committed.
		completeErr := u.Store.CompleteFeedCreate(ctx, registry.ID, topicHex)
		upd, rerr := reader.Latest(ctx, owner, topicBytes)
		if completeErr != nil {
			return fmt.Errorf("chunk feed updater: complete create record: %w", completeErr)
		}
		if rerr == nil && upd.Index == 0 && upd.Ref.String() == ref {
			return nil
		}
		return fmt.Errorf("create-only feed update: %w", registryswarm.ErrFeedAlreadyExists)
	}
	// docstore.ErrOutcomeUnknown and every other failure leave the pending
	// record for the caller to reconcile; never retried here.
	return fmt.Errorf("chunk feed updater: %w", werr)
}

// regular implements the non-create-only contract (rule b): the feed must have
// a done create record, else it is refused with a data-free error and zero
// chunk writes.
func (u *ChunkRegistryFeedUpdater) regular(ctx context.Context, registry Registry, reader *docstore.FeedReader, feed, ref, topicHex string, batch [32]byte) error {
	state, _, found, err := u.Store.FeedCreated(ctx, registry.ID, topicHex)
	if err != nil {
		return fmt.Errorf("chunk feed updater: read create record: %w", err)
	}
	if !found || state != FeedCreateDone {
		return errors.New("chunk feed updater: this control plane never created the feed; refusing a non-create update")
	}
	werr := u.withWriter(ctx, registry, reader, batch, func(w *docstore.FeedWriter) error {
		return w.Update(ctx, docstore.FeedUpdate{Feed: feed, Ref: ref, CreateOnly: false})
	})
	if werr != nil {
		return fmt.Errorf("chunk feed updater: %w", werr)
	}
	return nil
}

// withWriter builds the signer and writer INSIDE the key callback (so the
// plaintext key never escapes it) and runs fn.
func (u *ChunkRegistryFeedUpdater) withWriter(ctx context.Context, registry Registry, reader *docstore.FeedReader, batch [32]byte, fn func(*docstore.FeedWriter) error) error {
	return u.Keys.WithDecryptedFeedKey(ctx, registry.ID, func(key []byte) error {
		priv, err := crypto.DecodeSecp256k1PrivateKey(key)
		if err != nil {
			return fmt.Errorf("chunk feed updater: decode feed key: %w", err)
		}
		putter := chunkstore.NewStampingPutter(u.Chunks, LocalBatchStamper{
			Svc:        u.Stamps,
			RegistryID: registry.ID,
			BatchID:    batch,
		})
		writer := &docstore.FeedWriter{
			Reader: reader,
			Putter: putter,
			Signer: crypto.NewDefaultSigner(priv),
		}
		return fn(writer)
	})
}

// lockFeed returns an unlock for the (registry, topic) writer lock. Callers
// must hold it for the whole UpdateRegistryFeed call.
func (u *ChunkRegistryFeedUpdater) lockFeed(registryID int64, topicHex string) func() {
	key := fmt.Sprintf("%d/%s", registryID, topicHex)
	u.mu.Lock()
	if u.locks == nil {
		u.locks = map[string]*feedLock{}
	}
	l := u.locks[key]
	if l == nil {
		l = &feedLock{}
		u.locks[key] = l
	}
	l.refs++
	u.mu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		u.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(u.locks, key)
		}
		u.mu.Unlock()
	}
}

// normalizeFeedRef validates a 64-hex immutable reference (either case) and
// returns its lowercase form.
func normalizeFeedRef(s string) (string, error) {
	if len(s) != 64 || !isHexString(s) {
		return "", errors.New("chunk feed updater: ref must be exactly 64 hex characters")
	}
	return strings.ToLower(s), nil
}

// parseFeedBatchID validates a 64-hex postage batch id and returns its 32
// bytes.
func parseFeedBatchID(s string) ([32]byte, error) {
	var out [32]byte
	if len(s) != 64 || !isHexString(s) {
		return out, errors.New("chunk feed updater: batch id must be exactly 64 hex characters")
	}
	raw, err := hex.DecodeString(s)
	if err != nil {
		return out, errors.New("chunk feed updater: batch id must be exactly 64 hex characters")
	}
	copy(out[:], raw)
	return out, nil
}

// isHexString reports whether s is entirely hex characters (either case).
func isHexString(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
