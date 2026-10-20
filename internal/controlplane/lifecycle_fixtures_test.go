package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
)

// testBatchID maps a human-readable fixture label to a deterministic 32-byte
// batch identity. A 64-hex label is decoded verbatim; anything else is hashed.
func testBatchID(label string) [32]byte {
	if len(label) == 64 {
		if raw, err := hex.DecodeString(label); err == nil && len(raw) == 32 {
			var id [32]byte
			copy(id[:], raw)
			return id
		}
	}
	return sha256.Sum256([]byte("test-batch:" + label))
}

// seedPublishingRegistry creates the identity through the production creation
// path, claims its lifecycle lease, and performs the production atomic
// purchase-commit boundary. It exists so publication tests start from the
// post-purchase publishing state without a chain RPC; the lifecycle itself is
// covered by lifecycle_test.go.
func seedPublishingRegistry(t *testing.T, store *Store, service *Service, ownerID int64, slug, ens string, anonymousPull bool, batchLabel string) CreatedRegistry {
	t.Helper()
	ctx := context.Background()
	created, err := service.CreateRegistryWithQuote(ctx, ownerID, slug, ens, anonymousPull, RegistryQuoteInputs{
		SizeBytes:    1 << 20,
		DurationDays: 30,
		Redundancy:   "medium",
	})
	if err != nil {
		t.Fatalf("create lifecycle registry: %v", err)
	}
	committed, bootstrap := advanceLifecycleToPublishing(t, store, created.Registry.ID, batchLabel)
	return CreatedRegistry{Registry: committed, State: LifecycleStatePublishing, Bootstrap: bootstrap}
}

// advanceLifecycleToPublishing drives an already-created registry through the
// production forward transitions and the production atomic commit boundary.
func advanceLifecycleToPublishing(t *testing.T, store *Store, registryID int64, batchLabel string) (Registry, BootstrapPublication) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC()
	claim, ok, err := store.ClaimLifecycleRegistry(ctx, now, time.Minute)
	if err != nil {
		t.Fatalf("claim lifecycle: %v", err)
	}
	if !ok || claim.RegistryID != registryID {
		t.Fatalf("claimed (%d,%v), want registry %d", claim.RegistryID, ok, registryID)
	}
	for claim.State != LifecycleStateBuying {
		next := ""
		switch claim.State {
		case LifecycleStateCreated:
			next = LifecycleStateAwaitingFunds
		case LifecycleStateAwaitingFunds:
			next = LifecycleStateFunded
		case LifecycleStateFunded:
			next = LifecycleStateBuying
		default:
			t.Fatalf("unexpected fixture state %q", claim.State)
		}
		if err := store.TransitionRegistryLifecycle(ctx, claim, claim.State, next); err != nil {
			t.Fatalf("fixture transition %s -> %s: %v", claim.State, next, err)
		}
		claim.State = next
	}
	reg, err := store.FindRegistryByID(ctx, registryID)
	if err != nil {
		t.Fatalf("find fixture registry: %v", err)
	}
	batch := &chainpkg.BatchCreated{
		BatchID:     testBatchID(batchLabel),
		Owner:       common.HexToAddress(reg.FeedOwnerAddress),
		Depth:       20,
		BucketDepth: chainpkg.BucketDepth,
		Immutable:   true,
	}
	committed, err := store.CommitPurchasedBatch(ctx, claim, batch, now)
	if err != nil {
		t.Fatalf("commit fixture batch: %v", err)
	}
	if err := store.ReleaseLifecycleClaim(ctx, claim, now.Add(time.Second)); err != nil {
		t.Fatalf("release fixture claim: %v", err)
	}
	return committed, BootstrapPublication{
		FeedOwnerAddress: committed.FeedOwnerAddress,
		AuthPolicyFeed:   authPolicyFeedRef(committed),
		StampPolicyFeed:  stampPolicyFeedRef(committed),
	}
}
