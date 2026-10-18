package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

// hookObjectStore wraps an ObjectStore, counting writes/reads and firing an
// optional onPut AFTER a successful Put. It lets a test synchronise a registry
// failure into an EXACT reconcile stage (the failure is observed by the next
// lifecycle guard, never by a production hook).
type hookObjectStore struct {
	inner ObjectStore
	onPut func()
	mu    sync.Mutex
	puts  int
	gets  int
}

func (h *hookObjectStore) Put(ctx context.Context, data []byte, batchID string) (string, error) {
	h.mu.Lock()
	h.puts++
	onPut := h.onPut
	h.mu.Unlock()
	ref, err := h.inner.Put(ctx, data, batchID)
	if err == nil && onPut != nil {
		onPut()
	}
	return ref, err
}

func (h *hookObjectStore) Get(ctx context.Context, ref string) ([]byte, error) {
	h.mu.Lock()
	h.gets++
	h.mu.Unlock()
	return h.inner.Get(ctx, ref)
}

func (h *hookObjectStore) counts() (puts, gets int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.puts, h.gets
}

// hookFeedUpdater wraps a RegistryFeedUpdater, counting updates and firing an
// optional onUpdate AFTER the delegated update returns.
type hookFeedUpdater struct {
	inner    RegistryFeedUpdater
	onUpdate func()
	mu       sync.Mutex
	calls    int
}

func (h *hookFeedUpdater) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	h.mu.Lock()
	h.calls++
	onUpdate := h.onUpdate
	h.mu.Unlock()
	err := h.inner.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
	if err == nil && onUpdate != nil {
		onUpdate()
	}
	return err
}

func (h *hookFeedUpdater) updateCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

// hookFeedResolver wraps a FeedResolver, counting resolution attempts. The
// reconciler's verified read-back resolution MUST never be reached for a
// failed registry.
type hookFeedResolver struct {
	inner FeedResolver
	mu    sync.Mutex
	calls int
}

func (h *hookFeedResolver) ResolveFeed(ctx context.Context, feed string) (string, error) {
	h.mu.Lock()
	h.calls++
	h.mu.Unlock()
	return h.inner.ResolveFeed(ctx, feed)
}

func (h *hookFeedResolver) resolveCalls() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

// TestTerminalRegistryFailureCancelsPendingSibling proves that a job reaching
// the bounded terminal-failure rule atomically fails its registry AND
// terminally cancels a still-PENDING sibling job in the same step, and that the
// cancelled sibling is never reclaimed afterwards.
func TestTerminalRegistryFailureCancelsPendingSibling(t *testing.T) {
	h := newProvisioningHarness(t)
	ctx := context.Background()
	reg := h.createRegistry(t).Registry

	// Claim ONLY the one job that will terminally fail: a limit of 1 takes the
	// lowest id (the auth job, inserted first by CreateProvisionedRegistry),
	// so the sibling stamp job is genuinely left PENDING — not claimed.
	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 1)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("expected exactly 1 claimed job (the auth job), got %d", len(jobs))
	}
	auth := jobs[0]
	if auth.Kind != PublicationKindAuth {
		t.Fatalf("expected the lowest-id auth job to be claimed first, got kind %q", auth.Kind)
	}

	// The sibling is untouched BEFORE the failure: still pending and unowned.
	before, err := h.store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs before failure: %v", err)
	}
	stamp := jobByKind(t, before, PublicationKindStamp)
	if stamp.State != PublicationStatePending {
		t.Fatalf("sibling must be pending before the auth failure, got %q", stamp.State)
	}
	if stamp.ClaimedBy != "" || stamp.ClaimedUntil != nil {
		t.Fatalf("sibling must be unowned before the auth failure, got %q/%v", stamp.ClaimedBy, stamp.ClaimedUntil)
	}

	// Terminal failure on the auth job (maxAttempts=1). No sibling refs persisted.
	terminal, err := h.store.FailPublicationJob(ctx, auth.ID, worker, h.now, 1, time.Second, time.Minute, "upload failed")
	if err != nil {
		t.Fatalf("fail job: %v", err)
	}
	if !terminal {
		t.Fatal("expected terminal failure with maxAttempts=1")
	}

	// The registry atomically transitions to failed.
	registry, err := h.store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("expected registry failed, got %q", registry.ProvisioningState)
	}

	// The pending sibling is terminally cancelled with a data-free class and
	// cleared ownership.
	after, err := h.store.listJobsForRegistry(ctx, reg.ID)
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
	h.advance(h.reconciler.Lease + time.Hour)
	reclaimed, _, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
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
	h := newProvisioningHarness(t)
	ctx := context.Background()
	reg := h.createRegistry(t).Registry

	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	auth := jobByKind(t, jobs, PublicationKindAuth)
	stamp := jobByKind(t, jobs, PublicationKindStamp)

	// The stamp sibling has already completed its upload + feed stage and
	// persisted both refs while still merely 'claimed'.
	if err := h.store.SetPublicationObjectRef(ctx, stamp.ID, worker, "0xobjb"); err != nil {
		t.Fatalf("set sibling object ref: %v", err)
	}
	if err := h.store.SetPublicationFeedRef(ctx, stamp.ID, worker, "feed://0xowner/bb"); err != nil {
		t.Fatalf("set sibling feed ref: %v", err)
	}

	// Auth hits the bounded terminal rule.
	if _, err := h.store.FailPublicationJob(ctx, auth.ID, worker, h.now, 1, time.Second, time.Minute, "feed update failed"); err != nil {
		t.Fatalf("fail auth job: %v", err)
	}

	registry, err := h.store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	if registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("expected registry failed, got %q", registry.ProvisioningState)
	}

	after, err := h.store.listJobsForRegistry(ctx, reg.ID)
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
	if err := h.store.CompletePublicationJob(ctx, stamp.ID, worker, h.now); !errors.Is(err, errLostClaim) {
		t.Fatalf("cancelled sibling must reject old-owner completion, got %v", err)
	}
	if err := h.store.SetPublicationObjectRef(ctx, stamp.ID, worker, "0xnew"); !errors.Is(err, errLostClaim) {
		t.Fatalf("cancelled sibling must reject old-owner ref write, got %v", err)
	}

	// Provisioning is NOT satisfied by a failed sibling.
	done, err := h.store.RegistryProvisioningJobsComplete(ctx, reg.ID)
	if err != nil {
		t.Fatalf("provisioning complete: %v", err)
	}
	if done {
		t.Fatal("a failed registry must never report provisioning complete")
	}

	// Drive the REAL reconciliation path for the stale, already-claimed (and
	// now terminally cancelled) sibling AFTER the sibling failure, with
	// instrumented resolver/document deps. The persisted refs on the reloaded
	// job mean stages 1-2 would be skipped, so if the early lifecycle guard did
	// NOT stop first, the reconciler would proceed to the verified feed
	// resolution and object read-back. The guard must instead prevent ALL
	// network work — no feed write, no feed resolution, no object read-back —
	// and the job must never complete.
	docs := &hookObjectStore{inner: h.uploader}
	feeds := &hookFeedUpdater{inner: h.feeds}
	resolver := &hookFeedResolver{inner: h.feedStore}
	h.reconciler.Documents = docs
	h.reconciler.Feeds = feeds
	h.reconciler.ResolveFeeds = resolver
	// Make the stale sibling's stages 3-4 SUCCEED if (and only if) the guard is
	// absent: the stamp feed resolves to the job's persisted OBJECT ref (so the
	// verified resolution matches) and the object store returns exactly the job
	// payload. With the guard present, NONE of these are ever consulted.
	h.feedStore.Feeds[stampPolicyFeedRef(reg)] = cancelled.ObjectRef
	h.uploader.inner.refs[cancelled.ObjectRef] = cancelled.PayloadJSON

	if err := h.reconciler.reconcileJob(ctx, cancelled, worker, h.now); err != nil {
		t.Fatalf("reconcileJob for a stale sibling of a failed registry must be a no-op, got %v", err)
	}
	if puts, gets := docs.counts(); puts != 0 || gets != 0 {
		t.Fatalf("no object write/read may occur for the stale sibling, got puts=%d gets=%d", puts, gets)
	}
	if n := feeds.updateCalls(); n != 0 {
		t.Fatalf("no feed write may occur for the stale sibling, got %d", n)
	}
	if n := resolver.resolveCalls(); n != 0 {
		t.Fatalf("no feed resolution may occur for the stale sibling, got %d", n)
	}
	finalJobs, err := h.store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs after reconcile: %v", err)
	}
	for _, j := range finalJobs {
		if j.State == PublicationStateSucceeded {
			t.Fatalf("no job of a failed registry may complete, got %+v", j)
		}
	}

	// Even long past the lease, nothing is reclaimed.
	h.advance(h.reconciler.Lease + time.Hour)
	reclaimed, _, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("failed registry jobs must never be reclaimed, got %d", len(reclaimed))
	}
}

// TestReconcilerStopsBeforeFeedWriteAfterMidFlightRegistryFailure pins the
// FIRST material mid-flight window: the registry fails in the same transaction
// that persists stage 1's object ref. The upload and its ref persist, but a
// registry that has left provisioning must perform NO further network write —
// the new stage-1/stage-2 lifecycle guard must stop BEFORE the feed publication
// (and before any verification/completion). A test-only SQLite trigger performs
// the state transition AFTER the object_ref UPDATE, proving the exact
// post-persistence window without adding a production hook.
func TestReconcilerStopsBeforeFeedWriteAfterMidFlightRegistryFailure(t *testing.T) {
	h := newProvisioningHarness(t)
	ctx := context.Background()
	reg := h.createRegistry(t).Registry

	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 1)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Kind != PublicationKindAuth {
		t.Fatalf("expected exactly the auth job, got %+v", jobs)
	}
	auth := jobs[0]

	docs := &hookObjectStore{inner: h.uploader}
	feeds := &hookFeedUpdater{inner: h.feeds}
	resolver := &hookFeedResolver{inner: h.feedStore}
	h.reconciler.Documents = docs
	h.reconciler.Feeds = feeds
	h.reconciler.ResolveFeeds = resolver
	// Fail the registry only after SetPublicationObjectRef has durably updated
	// this job. The trigger runs inside that write transaction, after the row
	// update; the next lifecycle guard therefore observes an exact
	// post-object-ref-persistence failure.
	if _, err := h.store.DB.ExecContext(ctx, `create trigger fail_registry_after_object_ref
		after update of object_ref on registry_publication_jobs
		when new.id = `+fmt.Sprint(auth.ID)+` and old.object_ref = '' and new.object_ref <> ''
		begin
			update registries set provisioning_state = 'failed', failure_reason = 'mid-flight failure', retry_from_state = 'publishing', retryable = 1 where id = new.registry_id;
		end`); err != nil {
		t.Fatalf("install post-object-ref failure trigger: %v", err)
	}

	if err := h.reconciler.reconcileJob(ctx, auth, worker, h.now); err != nil {
		t.Fatalf("reconcileJob must stop cleanly, got %v", err)
	}
	puts, gets := docs.counts()
	if puts != 1 {
		t.Fatalf("stage 1 upload must have happened exactly once, got %d", puts)
	}
	if n := feeds.updateCalls(); n != 0 {
		t.Fatalf("no feed write may follow a mid-flight registry failure, got %d", n)
	}
	if n := resolver.resolveCalls(); n != 0 {
		t.Fatalf("no feed resolution may follow a mid-flight registry failure, got %d", n)
	}
	if gets != 0 {
		t.Fatalf("no object read-back may follow a mid-flight registry failure, got %d", gets)
	}

	after, err := h.store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	job := jobByKind(t, after, PublicationKindAuth)
	if job.ObjectRef == "" {
		t.Fatal("stage 1 must have persisted the object ref before the failure was observed")
	}
	if job.State == PublicationStateSucceeded {
		t.Fatal("no job may complete after a mid-flight registry failure")
	}
	if registry, err := h.store.FindRegistryByID(ctx, reg.ID); err != nil || registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("registry must be failed, got %+v err %v", registry, err)
	}

	h.advance(h.reconciler.Lease + time.Hour)
	reclaimed, _, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if len(reclaimed) != 0 {
		t.Fatalf("failed registry jobs must never be reclaimed, got %d", len(reclaimed))
	}
}

// TestReconcilerStopsBeforeVerificationAfterMidFlightFeedPublicationFailure pins
// the SECOND material mid-flight window: the registry fails in the same
// transaction that persists stage 2's feed ref. The feed IS published and its
// ref IS persisted, but the
// lifecycle guard immediately before the verified read-back path must prevent
// ALL subsequent verification/completion work. A test-only SQLite trigger runs
// AFTER the feed_ref UPDATE, proving the exact post-persistence window.
func TestReconcilerStopsBeforeVerificationAfterMidFlightFeedPublicationFailure(t *testing.T) {
	h := newProvisioningHarness(t)
	ctx := context.Background()
	reg := h.createRegistry(t).Registry

	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 1)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Kind != PublicationKindAuth {
		t.Fatalf("expected exactly the auth job, got %+v", jobs)
	}
	auth := jobs[0]

	docs := &hookObjectStore{inner: h.uploader}
	feeds := &hookFeedUpdater{inner: h.feeds}
	resolver := &hookFeedResolver{inner: h.feedStore}
	h.reconciler.Documents = docs
	h.reconciler.Feeds = feeds
	h.reconciler.ResolveFeeds = resolver
	// Fail the registry only after SetPublicationFeedRef has durably updated this
	// job. The next lifecycle guard therefore observes an exact
	// post-feed-ref-persistence failure.
	if _, err := h.store.DB.ExecContext(ctx, `create trigger fail_registry_after_feed_ref
		after update of feed_ref on registry_publication_jobs
		when new.id = `+fmt.Sprint(auth.ID)+` and old.feed_ref = '' and new.feed_ref <> ''
		begin
			update registries set provisioning_state = 'failed', failure_reason = 'mid-flight failure', retry_from_state = 'publishing', retryable = 1 where id = new.registry_id;
		end`); err != nil {
		t.Fatalf("install post-feed-ref failure trigger: %v", err)
	}

	if err := h.reconciler.reconcileJob(ctx, auth, worker, h.now); err != nil {
		t.Fatalf("reconcileJob must stop cleanly, got %v", err)
	}
	puts, gets := docs.counts()
	if puts != 1 {
		t.Fatalf("stage 1 upload must have happened exactly once, got %d", puts)
	}
	if n := feeds.updateCalls(); n != 1 {
		t.Fatalf("stage 2 feed publication must have happened exactly once, got %d", n)
	}
	if n := resolver.resolveCalls(); n != 0 {
		t.Fatalf("no verified feed resolution may follow a mid-flight failure, got %d", n)
	}
	if gets != 0 {
		t.Fatalf("no object read-back may follow a mid-flight failure, got %d", gets)
	}

	after, err := h.store.listJobsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	job := jobByKind(t, after, PublicationKindAuth)
	if job.FeedRef == "" {
		t.Fatal("stage 2 must have persisted the feed ref before the failure was observed")
	}
	if job.State == PublicationStateSucceeded {
		t.Fatal("no job may complete after a mid-flight registry failure")
	}
	if registry, err := h.store.FindRegistryByID(ctx, reg.ID); err != nil || registry.ProvisioningState != ProvisioningStateFailed {
		t.Fatalf("registry must be failed, got %+v err %v", registry, err)
	}

	h.advance(h.reconciler.Lease + time.Hour)
	reclaimed, _, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 10)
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
