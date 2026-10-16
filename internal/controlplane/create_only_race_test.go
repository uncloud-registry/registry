package controlplane

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/publish"
)

// racingCreateUpdater simulates a racing creator at the updater boundary: on a
// CREATE-ONLY update it lets a different writer win the feed FIRST, then
// delegates to the inner updater, which (create-only + existing) must return
// ErrFeedAlreadyExists without any write.
type racingCreateUpdater struct {
	inner     RegistryFeedUpdater
	feeds     *MemoryRegistryFeedStore
	racingRef string
}

func (r racingCreateUpdater) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	if createOnly {
		r.feeds.mu.Lock()
		r.feeds.Feeds[feed] = r.racingRef
		r.feeds.mu.Unlock()
	}
	return r.inner.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
}

// TestFeedSignerCreateOnlyRaceDetectedAsGenerationConflict proves the signer
// maps a definite already-exists outcome from the updater to a GENERATION
// CONFLICT (never a success), releases the claim for a later retry (the row
// returns to pending), and never overwrites the existing feed. This is the
// memory-fake model of the chunk-network create-only race: between the signer's
// own resolution (feed absent) and the updater's write, a different process
// created the feed.
func TestFeedSignerCreateOnlyRaceDetectedAsGenerationConflict(t *testing.T) {
	req := validCommitReq(1, "batch-1")
	fx := simpleArtifact(t, '1', '2', '3', 100, 100)
	w := newFeedTestWorld(t, req, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: refHex('c'),
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')},
		artifact:   &fx,
	})
	req.RegistryID = w.registry.ID
	w.fillTopic(&req)
	// The repository feed is conclusively absent: creation is allowed.
	delete(w.feedStore.Feeds, w.repoTopic)

	racingRef := refHex('d')
	w.signer.Feeds = racingCreateUpdater{inner: w.signer.Feeds, feeds: w.feedStore, racingRef: racingRef}

	_, err := w.signer.Commit(context.Background(), req)
	if !errors.Is(err, errFeedSignerGenerationConflict) {
		t.Fatalf("already-exists on create-only must be a generation conflict, got %v", err)
	}
	// The existing feed is never overwritten.
	if got := w.feedStore.Feeds[w.repoTopic]; got != racingRef {
		t.Fatalf("existing feed must never be overwritten: got %q want the racing creator's %q", got, racingRef)
	}
	// Definite no-write by THIS operation: the claim is released for a later
	// retry, and the operation is NOT completed as a success.
	op, err := w.store.GetFeedSignerOperation(context.Background(), req.OperationID)
	if err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if op.State != FeedSignerOpPending {
		t.Fatalf("definite already-exists must release the claim to pending, got %q", op.State)
	}

	// A retry re-resolves and conflicts again WITHOUT a second advancement:
	// the feed now exists at generation 1, so the generation guard fails
	// closed even without the simulated racer.
	w.docs.Documents[racingRef] = mustRepoDoc(t, testRepo, 1)
	if _, err := w.signer.Commit(context.Background(), req); !errors.Is(err, errFeedSignerGenerationConflict) {
		t.Fatalf("retry after already-exists must conflict again (feed now exists), got %v", err)
	}
	if got := w.feedStore.Feeds[w.repoTopic]; got != racingRef {
		t.Fatalf("retry must not advance or overwrite the feed: got %q", got)
	}
}

// uncertainCreateUpdater models the round-2 uncertain outcome at the updater
// boundary: the write returned success but the effective-feed read-back was
// UNAVAILABLE (still absent past the bound, 5xx, decode failure, deadline). The
// write may have applied, so the updater returns an ordinary DEPENDENCY error
// — never ErrFeedAlreadyExists (not a definite conflict) and never success.
// The signer MUST respond by keeping its durable lease so a later retry
// resolves the effective feed before any other update can advance it.
type uncertainCreateUpdater struct{}

func (uncertainCreateUpdater) UpdateRegistryFeed(_ context.Context, _ Registry, _ string, _ string, _ string, createOnly bool) error {
	if !createOnly {
		return errors.New("uncertain create updater must only see create-only updates")
	}
	return errors.New("create-only feed verification: feed resolution failed")
}

// TestFeedSignerCreateOnlyUncertainUpdateKeepsLease proves the signer's
// uncertain handling: when a create-only update's write cannot be verified by
// the effective-feed read-back (read-back unavailable → an ordinary dependency
// error, NOT ErrFeedAlreadyExists), the durable lease is KEPT — the operation
// stays processing — so a retry is forced to resolve the effective feed before
// any other update can advance it; a DIFFERENT first-push operation on the same
// feed is blocked while the lease is live; and after the lease expires with the
// feed settled at the target, an identical retry resolves IDEMPOTENTLY (done
// path) with ZERO second advancement.
func TestFeedSignerCreateOnlyUncertainUpdateKeepsLease(t *testing.T) {
	req := validCommitReq(1, "batch-1")
	fx := simpleArtifact(t, '1', '2', '3', 100, 100)
	w := newFeedTestWorld(t, req, feedDocSet{
		currentRef: refHex('b'), currentGen: 0, targetRef: refHex('a'), targetGen: 1, stampRef: refHex('c'),
		targetTags: map[string]string{"latest": "sha256:" + refHex('a')},
		artifact:   &fx,
	})
	req.RegistryID = w.registry.ID
	w.fillTopic(&req)
	ctx := context.Background()
	// Generation-zero creation: the repository feed is conclusively absent.
	delete(w.feedStore.Feeds, w.repoTopic)

	// First attempt: create-only write goes out, read-back unavailable.
	w.signer.Feeds = uncertainCreateUpdater{}
	_, err := w.signer.Commit(ctx, req)
	if !errors.Is(err, errFeedSignerBackend) {
		t.Fatalf("unverifiable create-only write must surface as a backend (dependency) error, got %v", err)
	}
	if errors.Is(err, errFeedSignerGenerationConflict) {
		t.Fatalf("an UNVERIFIABLE write is NOT a definite conflict, got %v", err)
	}
	// The lease is KEPT: the operation stays processing (never released to
	// pending, never succeeded) with a live lease — the uncertain write is
	// not resolved until a later retry re-resolves the effective feed.
	op, err := w.store.GetFeedSignerOperation(ctx, req.OperationID)
	if err != nil {
		t.Fatalf("load operation: %v", err)
	}
	if op.State != FeedSignerOpProcessing {
		t.Fatalf("uncertain create-only failure must keep the operation processing, got %q", op.State)
	}
	if op.LeaseUntil == nil || !op.LeaseUntil.After(time.Now()) {
		t.Fatalf("uncertain failure must keep a live lease, got %v", op.LeaseUntil)
	}

	// A DIFFERENT first-push operation on the same feed is BLOCKED while the
	// lease is live: its claim collides with the (registry, topic) processing
	// gate, so it can never advance or overwrite the uncertain feed.
	racing := req
	racing.OperationID = "first-push-racing"
	racing.Reference = refHex('d')
	if _, err := w.signer.Commit(ctx, racing); !errors.Is(err, errFeedSignerBackend) {
		t.Fatalf("a distinct operation must be blocked while the uncertain lease is live, got %v", err)
	}
	if _, ok := w.feedStore.Feeds[w.repoTopic]; ok {
		t.Fatal("no operation may advance the feed while the uncertain lease is live")
	}

	// The uncertain write actually applied: the feed now settles at the target.
	// Age the lease (a crashed/uncertain attempt that never resolved) and retry
	// the IDENTICAL request: it re-resolves, observes the feed already at the
	// target, and completes WITHOUT a second advancement.
	w.feedStore.Feeds[w.repoTopic] = publish.CanonicalReference(req.Reference) // settled externally
	pastNanos := timeToNanos(time.Now().UTC().Add(-time.Minute))
	if _, err := w.store.DB.ExecContext(ctx,
		`update feed_signer_operations set lease_until = ? where operation_id = ?`, pastNanos, req.OperationID); err != nil {
		t.Fatalf("age lease: %v", err)
	}
	counting := &countingFeedUpdater{inner: w.feedStore}
	w.signer.Feeds = counting
	result, err := w.signer.Commit(ctx, req)
	if err != nil {
		t.Fatalf("identical retry must resolve the uncertain creation: %v", err)
	}
	if result.OperationID != req.OperationID || result.Feed != req.Topic || result.Reference != publish.CanonicalReference(req.Reference) {
		t.Fatalf("unexpected resolution result: %+v", result)
	}
	if got := counting.count(); got != 0 {
		t.Fatalf("resolution must not re-run the external feed update, got %d", got)
	}
	op, err = w.store.GetFeedSignerOperation(ctx, req.OperationID)
	if err != nil {
		t.Fatalf("reload operation: %v", err)
	}
	if op.State != FeedSignerOpSucceeded {
		t.Fatalf("the retried operation must settle as succeeded, got %q", op.State)
	}
}
