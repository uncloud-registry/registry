package controlplane

import (
	"context"
	"errors"
	"testing"
	"time"
)

// jobByKind returns the single job of the given kind or fails the test.
func jobByKind(t *testing.T, jobs []PublicationJob, kind string) PublicationJob {
	t.Helper()
	for _, j := range jobs {
		if j.Kind == kind {
			return j
		}
	}
	t.Fatalf("no %s job in %+v", kind, jobs)
	return PublicationJob{}
}

func createCancellationRegistry(t *testing.T, store *Store, slug, feedOwner string) Registry {
	t.Helper()
	owner := seedProvisioningOwner(t, store)
	reg, err := store.CreateProvisionedRegistry(context.Background(), Registry{
		Slug: slug, Host: slug + ".registry.test", ENSName: slug + ".eth",
		OwnerUserID: owner.ID, FeedOwnerAddress: feedOwner, DefaultStampBatchID: "batch-cancel",
	}, newTestFeedKeyCipherForStore(t), []byte("01234567890123456789012345678901"),
		[]byte(testAuthPayload), []byte(testStampPayload))
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	return reg
}

// TestTerminalRegistryFailureCancelsPendingSibling proves that a job reaching
// the bounded terminal-failure rule atomically fails its registry AND
// terminally cancels a still-PENDING sibling job in the same step, and that the
// cancelled sibling is never reclaimed afterwards.
func TestTerminalRegistryFailureCancelsPendingSibling(t *testing.T) {
	store := newProvisioningStore(t)
	ctx := context.Background()
	reg := createCancellationRegistry(t, store, "cancelpend", "0xcancelp")

	now := time.Now().UTC()
	lease := 10 * time.Second
	jobs, worker, err := store.ClaimStalePublicationJobs(ctx, now, lease, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 claimed jobs, got %d", len(jobs))
	}
	auth := jobByKind(t, jobs, PublicationKindAuth)
	stamp := jobByKind(t, jobs, PublicationKindStamp)

	// Terminal failure on the auth job (maxAttempts=1). No sibling refs persisted.
	terminal, err := store.FailPublicationJob(ctx, auth.ID, worker, now, 1, time.Second, time.Minute, "upload failed")
	if err != nil {
		t.Fatalf("fail job: %v", err)
	}
	if !terminal {
		t.Fatal("expected terminal failure with maxAttempts=1")
	}

	// The registry atomically transitions to failed.
	registry, err := store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("expected registry failed, got %q", registry.ProvisioningState)
	}

	// The pending sibling is terminally cancelled with a data-free class and
	// cleared ownership.
	after, err := store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	cancelled := jobByKind(t, after, PublicationKindStamp)
	if cancelled.ID != stamp.ID {
		t.Fatalf("unexpected stamp job id: %d", cancelled.ID)
	}
	if cancelled.State != PublicationStateFailed {
		t.Fatalf("pending sibling must be failed, got %q", cancelled.State)
	}
	if cancelled.LastError != siblingCancelledError {
		t.Fatalf("cancelled sibling last_error = %q, want %q", cancelled.LastError, siblingCancelledError)
	}
	if cancelled.ClaimedBy != "" || cancelled.ClaimedUntil != nil {
		t.Fatalf("cancelled sibling must clear ownership, got %q/%v", cancelled.ClaimedBy, cancelled.ClaimedUntil)
	}

	// No job of a failed registry is ever reclaimed, even long past its lease.
	reclaimed, _, err := store.ClaimStalePublicationJobs(ctx, now.Add(lease+time.Hour), lease, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("failed registry jobs must never be reclaimed, got %d", len(reclaimed))
	}
}

// TestTerminalRegistryFailureCancelsClaimedSiblingWithPersistedRefs proves the
// hardest case: an already-CLAIMED sibling that has already persisted its
// object/feed refs is still terminally cancelled at the registry's failure, the
// old worker can neither complete nor overwrite it (lost claim), it is never
// reclaimed, and it never satisfies provisioning completion.
func TestTerminalRegistryFailureCancelsClaimedSiblingWithPersistedRefs(t *testing.T) {
	store := newProvisioningStore(t)
	ctx := context.Background()
	reg := createCancellationRegistry(t, store, "cancelclaimed", "0xcancelc")

	now := time.Now().UTC()
	lease := 10 * time.Second
	jobs, worker, err := store.ClaimStalePublicationJobs(ctx, now, lease, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	auth := jobByKind(t, jobs, PublicationKindAuth)
	stamp := jobByKind(t, jobs, PublicationKindStamp)

	// The stamp sibling has already completed its upload + feed stage and
	// persisted both refs while still merely 'claimed'.
	if err := store.SetPublicationObjectRef(ctx, stamp.ID, worker, "0xobjb"); err != nil {
		t.Fatalf("set sibling object ref: %v", err)
	}
	if err := store.SetPublicationFeedRef(ctx, stamp.ID, worker, "feed://0xowner/bb"); err != nil {
		t.Fatalf("set sibling feed ref: %v", err)
	}

	// Auth hits the bounded terminal rule.
	if _, err := store.FailPublicationJob(ctx, auth.ID, worker, now, 1, time.Second, time.Minute, "feed update failed"); err != nil {
		t.Fatalf("fail auth job: %v", err)
	}

	registry, err := store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("expected registry failed, got %q", registry.ProvisioningState)
	}

	after, err := store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	cancelled := jobByKind(t, after, PublicationKindStamp)
	if cancelled.State != PublicationStateFailed {
		t.Fatalf("claimed sibling must be failed, got %q", cancelled.State)
	}
	if cancelled.LastError != siblingCancelledError {
		t.Fatalf("cancelled sibling last_error = %q, want %q", cancelled.LastError, siblingCancelledError)
	}
	if cancelled.ClaimedBy != "" || cancelled.ClaimedUntil != nil {
		t.Fatalf("cancelled sibling must clear ownership, got %q/%v", cancelled.ClaimedBy, cancelled.ClaimedUntil)
	}
	// The persisted refs remain as durable evidence; they are inert on a failed
	// terminal job and must not be treated as a completion.
	if cancelled.ObjectRef != "0xobjb" || cancelled.FeedRef != "feed://0xowner/bb" {
		t.Fatalf("cancelled sibling refs must be preserved, got %q/%q", cancelled.ObjectRef, cancelled.FeedRef)
	}

	// The previous owner can no longer complete or overwrite the cancelled job.
	if err := store.CompletePublicationJob(ctx, stamp.ID, worker, now); !errors.Is(err, errLostClaim) {
		t.Fatalf("cancelled sibling must reject old-owner completion, got %v", err)
	}
	if err := store.SetPublicationObjectRef(ctx, stamp.ID, worker, "0xnew"); !errors.Is(err, errLostClaim) {
		t.Fatalf("cancelled sibling must reject old-owner ref write, got %v", err)
	}

	// Provisioning is NOT satisfied by a failed sibling.
	done, err := store.RegistryProvisioningJobsComplete(ctx, reg.ID)
	if err != nil {
		t.Fatalf("provisioning complete: %v", err)
	}
	if done {
		t.Fatal("a failed registry must never report provisioning complete")
	}

	reclaimed, _, err := store.ClaimStalePublicationJobs(ctx, now.Add(lease+time.Hour), lease, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("failed registry jobs must never be reclaimed, got %d", len(reclaimed))
	}
}

// TestReconcilerSkipsNonProvisioningRegistryWithoutNetworkWrites proves the
// reconcileJob lifecycle revalidation: a job claimed before its registry failed
// (out-of-band) performs no network write and never completes, even though the
// claim token is still valid.
func TestReconcilerSkipsNonProvisioningRegistryWithoutNetworkWrites(t *testing.T) {
	h := newProvisioningHarness(t)
	ctx := context.Background()
	created := h.createRegistry(t)
	reg := created.Registry

	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(jobs) != 2 {
		t.Fatalf("expected 2 claimed jobs, got %d", len(jobs))
	}

	// The registry fails out-of-band while both jobs are still claimed (this is
	// the defensive path: the atomic sibling-cancellation did not run).
	if err := h.store.MarkRegistryFailed(ctx, reg.ID); err != nil {
		t.Fatalf("mark registry failed: %v", err)
	}

	putsBefore := h.uploader.putCalls()
	authFeed := authPolicyFeedRef(reg)
	stampFeed := stampPolicyFeedRef(reg)

	for _, job := range jobs {
		if err := h.reconciler.reconcileJob(ctx, job, worker, h.now); err != nil {
			t.Fatalf("reconcileJob on failed registry must be a no-op, got %v", err)
		}
	}

	if got := h.uploader.putCalls(); got != putsBefore {
		t.Fatalf("no network upload may occur for a failed registry, got %d new puts", got-putsBefore)
	}
	if h.feedStore.Feeds[authFeed] != "" || h.feedStore.Feeds[stampFeed] != "" {
		t.Fatal("no feed may be published for a failed registry")
	}

	after, err := h.store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	for _, j := range after {
		if j.State == PublicationStateSucceeded {
			t.Fatalf("no job of a failed registry may complete, got %+v", j)
		}
	}
	done, err := h.store.RegistryProvisioningJobsComplete(ctx, reg.ID)
	if err != nil {
		t.Fatalf("provisioning complete: %v", err)
	}
	if done {
		t.Fatal("a failed registry must never report provisioning complete")
	}

	// Even long past the lease, the claimed jobs of an out-of-band-failed
	// registry are never reclaimed: the claim join excludes non-provisioning
	// registries as a second line of defense.
	h.advance(h.reconciler.Lease + time.Hour)
	reclaimed, _, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("claimed jobs of a failed registry must never be reclaimed, got %d", len(reclaimed))
	}
}

// TestReconcilerRunOnceDoesNothingAfterAtomicRegistryFailure proves the
// end-to-end worker path: after a sibling's terminal failure atomically fails
// the registry and cancels its sibling, subsequent passes claim nothing and
// perform no network write.
func TestReconcilerRunOnceDoesNothingAfterAtomicRegistryFailure(t *testing.T) {
	h := newProvisioningHarness(t)
	ctx := context.Background()
	created := h.createRegistry(t)
	reg := created.Registry

	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	auth := jobByKind(t, jobs, PublicationKindAuth)
	if _, err := h.store.FailPublicationJob(ctx, auth.ID, worker, h.now, 1, 0, 0, "upload failed"); err != nil {
		t.Fatalf("terminal fail: %v", err)
	}

	putsBefore := h.uploader.putCalls()
	h.advance(30 * time.Second)
	if err := h.reconciler.RunOnce(ctx); err != nil {
		t.Fatalf("run once after registry failure: %v", err)
	}
	if got := h.uploader.putCalls(); got != putsBefore {
		t.Fatalf("no upload may occur after registry failure, got %d new puts", got-putsBefore)
	}

	registry, err := h.store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("registry must stay failed, got %q", registry.ProvisioningState)
	}
}
