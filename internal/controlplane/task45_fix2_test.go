package controlplane

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/spec"
)

func fix2Reconciler(t *testing.T, h *provisioningHarness) *Reconciler {
	t.Helper()
	rec, err := h.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.MaxAttempts = 1
	rec.BackoffBase = 0
	rec.BackoffMax = 0
	rec.Lease = 10 * time.Second
	rec.now = func() time.Time { return h.now }
	return rec
}

func fix2RepoJob(t *testing.T, h *provisioningHarness) (Registry, PublicationJob, string) {
	t.Helper()
	h.createRegistry(t)
	ctx := context.Background()
	h.advance(time.Second)
	jobs, worker, err := h.store.ClaimStalePublicationJobs(ctx, h.now, h.reconciler.Lease, 3)
	if err != nil {
		t.Fatalf("claim jobs: %v", err)
	}
	for _, job := range jobs {
		if job.Kind == PublicationKindRepoIndex {
			reg, err := h.store.FindRegistryByID(ctx, job.RegistryID)
			if err != nil {
				t.Fatalf("find registry: %v", err)
			}
			return reg, job, worker
		}
	}
	t.Fatalf("no repo-index job in %+v", jobs)
	return Registry{}, PublicationJob{}, ""
}

// TestTask45Fix2RetryRepublishesPostFeedFailure proves a job that exhausted its
// attempts after persisting feed_ref but before verified resolution does not
// wedge on lifecycle retry: the retry clears the feed-stage marker while
// preserving the uploaded object, then the next pass republishes and verifies.
func TestTask45Fix2RetryRepublishesPostFeedFailure(t *testing.T) {
	ctx := context.Background()
	h := newProvisioningHarness(t)
	created := h.createRegistry(t)
	reg := created.Registry

	// First pass: every feed update is a no-op, so stage 2 persists feed_ref
	// but stage 3 resolves the feed to nothing and exhausts attempts.
	h.service.Publisher.Feeds = noopFeedUpdater{}
	h.reconciler = fix2Reconciler(t, h)
	if err := h.reconciler.RunOnce(ctx); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	failed := h.registryForTest(t, reg.ID)
	if failed.ProvisioningState != LifecycleStateFailed {
		t.Fatalf("state after post-feed failure = %q, want failed", failed.ProvisioningState)
	}
	before := bootstrapJobKinds(t, h.store, reg.ID)
	authBefore := before[PublicationKindAuth]
	if authBefore.ObjectRef == "" || authBefore.FeedRef == "" {
		t.Fatalf("auth job did not reach the post-feed-ref failure window: %+v", authBefore)
	}
	if got := before[PublicationKindStamp].State; got == PublicationStateSucceeded {
		t.Fatal("stamp must not succeed behind a failed sibling")
	}

	if err := h.store.RetryRegistryLifecycle(ctx, reg.ID); err != nil {
		t.Fatalf("retry lifecycle: %v", err)
	}
	restored := bootstrapJobKinds(t, h.store, reg.ID)
	for _, kind := range []string{PublicationKindAuth, PublicationKindStamp, PublicationKindRepoIndex} {
		job := restored[kind]
		if job.State != PublicationStatePending {
			t.Fatalf("%s state after retry = %q, want pending", kind, job.State)
		}
		if job.FeedRef != "" {
			t.Fatalf("%s retained feed_ref %q as proof after retry", kind, job.FeedRef)
		}
	}
	if restored[PublicationKindAuth].ObjectRef != authBefore.ObjectRef {
		t.Fatalf("retry discarded the safe uploaded object ref: got %q want %q",
			restored[PublicationKindAuth].ObjectRef, authBefore.ObjectRef)
	}

	// The real updater now publishes; if feed_ref survived retry the stage
	// would be skipped and the job would fail resolution again.
	h.service.Publisher.Feeds = h.feeds
	h.reconciler = fix2Reconciler(t, h)
	if err := h.reconciler.RunOnce(ctx); err != nil {
		t.Fatalf("republish reconcile: %v", err)
	}
	if got := h.registryForTest(t, reg.ID).ProvisioningState; got != LifecycleStateReady {
		t.Fatalf("state after republish = %q, want ready", got)
	}
	for kind, job := range bootstrapJobKinds(t, h.store, reg.ID) {
		if job.State != PublicationStateSucceeded {
			t.Fatalf("%s state after republish = %q, want succeeded", kind, job.State)
		}
		feed, err := h.reconciler.feedRefForJob(reg, kind)
		if err != nil {
			t.Fatalf("feed for %s: %v", kind, err)
		}
		if got := h.feedStore.Feeds[feed]; got != job.ObjectRef {
			t.Fatalf("%s feed resolves to %q, want republished object %q", kind, got, job.ObjectRef)
		}
	}
}

// TestTask45Fix2ReconcilerRejectsNonCanonicalRepoIndexBeforeWrites bypasses the
// database trigger (test-only) so the reconciler's independent validation is
// exercised against each rejected payload family.
func TestTask45Fix2ReconcilerRejectsNonCanonicalRepoIndexBeforeWrites(t *testing.T) {
	cases := []struct {
		name    string
		payload func(host string) string
	}{
		{"wrong host", func(string) string { return `{"version":1,"registry":"other.example.test","repos":{}}` }},
		{"nonempty repos", func(host string) string {
			return `{"version":1,"registry":"` + host + `","repos":{"repo":{"stateFeed":"feed://owner/repo","createdAt":"2026-01-01T00:00:00Z","stamp":"management"}}}`
		}},
		{"malformed repo entry", func(host string) string {
			return `{"version":1,"registry":"` + host + `","repos":{"repo":{}}}`
		}},
		{"extra field", func(host string) string {
			return `{"version":1,"registry":"` + host + `","repos":{},"extra":true}`
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newProvisioningHarness(t)
			reg, job, worker := fix2RepoJob(t, h)
			for _, trigger := range []string{"registry_publication_jobs_repo_index_insert", "registry_publication_jobs_repo_index_update"} {
				if _, err := h.store.DB.Exec(`drop trigger if exists ` + trigger); err != nil {
					t.Fatalf("drop trigger %s: %v", trigger, err)
				}
			}
			payload := tc.payload(reg.Host)
			if _, err := h.store.DB.Exec(`update registry_publication_jobs set payload_json = ? where id = ?`, payload, job.ID); err != nil {
				t.Fatalf("inject invalid payload: %v", err)
			}
			job.PayloadJSON = []byte(payload)
			if err := h.reconciler.reconcileJob(context.Background(), job, worker, h.now); err != nil {
				t.Fatalf("reconcileJob returned fatal error: %v", err)
			}
			if puts := h.uploader.putCalls(); puts != 0 {
				t.Fatalf("invalid repo-index payload caused %d object writes", puts)
			}
			feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
			if ref, ok := h.feedStore.Feeds[feed]; ok {
				t.Fatalf("invalid repo-index payload wrote feed %s -> %s", feed, ref)
			}
			stored, err := h.store.GetPublicationJob(context.Background(), job.ID)
			if err != nil {
				t.Fatalf("read job: %v", err)
			}
			if stored.State == PublicationStateSucceeded {
				t.Fatalf("invalid repo-index job succeeded: %+v", stored)
			}
			if stored.LastError != "repo-index payload invalid" {
				t.Fatalf("last_error = %q, want repo-index payload invalid", stored.LastError)
			}
		})
	}
}

type fix2GetHookStore struct {
	inner ObjectStore
	onGet func()
}

func (s *fix2GetHookStore) Put(ctx context.Context, data []byte, batchID string) (string, error) {
	return s.inner.Put(ctx, data, batchID)
}

func (s *fix2GetHookStore) Get(ctx context.Context, ref string) ([]byte, error) {
	data, err := s.inner.Get(ctx, ref)
	if err == nil && s.onGet != nil {
		s.onGet()
	}
	return data, err
}

// TestTask45Fix2RepoIndexCompletionFencedAgainstLostClaim pins the completion
// race: the claim is lost or cancelled AFTER verified read-back but BEFORE the
// head/completion write. A stale worker must mutate neither the head nor job.
func TestTask45Fix2RepoIndexCompletionFencedAgainstLostClaim(t *testing.T) {
	for _, tc := range []struct {
		name   string
		steal  string
		state  string
		worker string
	}{
		{
			name:   "reclaimed",
			steal:  `update registry_publication_jobs set claimed_by = 'new-worker' where id = ?`,
			state:  PublicationStateClaimed,
			worker: "new-worker",
		},
		{
			name: "cancelled",
			steal: `update registry_publication_jobs
				set state = 'failed', claimed_by = '', claimed_until = null,
					last_error = 'cancelled', completed_at = null where id = ?`,
			state: PublicationStateFailed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newProvisioningHarness(t)
			reg, job, worker := fix2RepoJob(t, h)
			var hookErr error
			h.reconciler.Documents = &fix2GetHookStore{inner: h.uploader, onGet: func() {
				_, hookErr = h.store.DB.Exec(tc.steal, job.ID)
			}}
			if err := h.reconciler.reconcileJob(context.Background(), job, worker, h.now); err != nil {
				t.Fatalf("reconcileJob returned fatal error: %v", err)
			}
			if hookErr != nil {
				t.Fatalf("steal/cancel claim: %v", hookErr)
			}
			feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
			confirmed, _, err := h.store.RepoIndexHeads(context.Background(), reg.ID, feed)
			if err != nil {
				t.Fatalf("read repo-index heads: %v", err)
			}
			if confirmed != "" {
				t.Fatalf("lost claim still confirmed head %q", confirmed)
			}
			stored, err := h.store.GetPublicationJob(context.Background(), job.ID)
			if err != nil {
				t.Fatalf("read job: %v", err)
			}
			if stored.State != tc.state {
				t.Fatalf("job state = %q, want %q", stored.State, tc.state)
			}
			if stored.State == PublicationStateSucceeded {
				t.Fatal("lost/cancelled claim still completed the job")
			}
			if tc.worker != "" && stored.ClaimedBy != tc.worker {
				t.Fatalf("claim owner = %q, want %q", stored.ClaimedBy, tc.worker)
			}
		})
	}
}

func TestTask45Fix2RepoIndexPayloadForTestRegistry(t *testing.T) {
	h := newProvisioningHarness(t)
	reg := h.createRegistry(t).Registry
	want := fmt.Sprintf(`{"version":1,"registry":%q,"repos":{}}`, reg.Host)
	job := bootstrapJobKinds(t, h.store, reg.ID)[PublicationKindRepoIndex]
	if string(job.PayloadJSON) != want {
		t.Fatalf("repo-index payload = %s, want %s", job.PayloadJSON, want)
	}
}
