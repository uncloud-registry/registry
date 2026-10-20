package controlplane

import (
	"context"
	"errors"
	"testing"

	"github.com/uncloud-registry/registry/internal/spec"
)

func fix2PrepareRepoJob(t *testing.T) (*provisioningHarness, Registry, PublicationJob, string, string, string) {
	t.Helper()
	h := newProvisioningHarness(t)
	reg, job, worker := fix2RepoJob(t, h)
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	object := "ref-repo-index-atomic"
	ctx := context.Background()
	if err := h.store.SetPublicationObjectRef(ctx, job.ID, worker, object); err != nil {
		t.Fatalf("set object ref: %v", err)
	}
	if err := h.store.SetPublicationFeedRef(ctx, job.ID, worker, feed); err != nil {
		t.Fatalf("set feed ref: %v", err)
	}
	return h, reg, job, worker, feed, object
}

func TestTask45Fix2CompleteRepoIndexPublicationJobAtomicSuccess(t *testing.T) {
	h, reg, job, worker, feed, object := fix2PrepareRepoJob(t)
	ctx := context.Background()
	if err := h.store.CompleteRepoIndexPublicationJob(ctx, job.ID, worker, reg.ID, feed, object, h.now); err != nil {
		t.Fatalf("complete repo-index job: %v", err)
	}
	confirmed, intended, err := h.store.RepoIndexHeads(ctx, reg.ID, feed)
	if err != nil {
		t.Fatalf("read heads: %v", err)
	}
	if confirmed != object || intended != "" {
		t.Fatalf("heads = %q/%q, want %q/empty", confirmed, intended, object)
	}
	stored, err := h.store.GetPublicationJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("read job: %v", err)
	}
	if stored.State != PublicationStateSucceeded || stored.ClaimedBy != "" || stored.ClaimedUntil != nil {
		t.Fatalf("job completion = %+v, want succeeded with cleared lease", stored)
	}
	regAfter, err := h.store.FindRegistryByID(ctx, reg.ID)
	if err != nil {
		t.Fatalf("read registry: %v", err)
	}
	if regAfter.ProvisioningState != ProvisioningStateProvisioning {
		t.Fatalf("registry state = %q, want still publishing", regAfter.ProvisioningState)
	}
}

func TestTask45Fix2CompleteRepoIndexPublicationJobRejectsLostIdentity(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string)
	}{
		{
			name: "wrong feed",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				return worker, "feed://wrong/feed", object
			},
		},
		{
			name: "wrong object",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				return worker, feed, "ref-wrong"
			},
		},
		{
			name: "wrong worker",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				return "other-worker", feed, object
			},
		},
		{
			name: "reclaimed",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				if _, err := h.store.DB.Exec(`update registry_publication_jobs set claimed_by = 'new-worker' where id = ?`, job.ID); err != nil {
					t.Fatalf("reclaim job: %v", err)
				}
				return worker, feed, object
			},
		},
		{
			name: "cancelled",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				if _, err := h.store.DB.Exec(`update registry_publication_jobs
					set state = 'failed', claimed_by = '', claimed_until = null,
						last_error = 'cancelled', completed_at = null where id = ?`, job.ID); err != nil {
					t.Fatalf("cancel job: %v", err)
				}
				return worker, feed, object
			},
		},
		{
			name: "registry no longer publishing",
			mutate: func(t *testing.T, h *provisioningHarness, reg Registry, job PublicationJob, worker, feed, object string) (string, string, string) {
				if _, err := h.store.DB.Exec(`update registries
					set provisioning_state = 'failed', failure_reason = 'failed',
						retry_from_state = 'publishing', retryable = 1 where id = ?`, reg.ID); err != nil {
					t.Fatalf("fail registry: %v", err)
				}
				return worker, feed, object
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, reg, job, worker, feed, object := fix2PrepareRepoJob(t)
			ctx := context.Background()
			gotWorker, gotFeed, gotObject := tc.mutate(t, h, reg, job, worker, feed, object)
			err := h.store.CompleteRepoIndexPublicationJob(ctx, job.ID, gotWorker, reg.ID, gotFeed, gotObject, h.now)
			if !errors.Is(err, errLostClaim) {
				t.Fatalf("error = %v, want errLostClaim", err)
			}
			confirmed, _, err := h.store.RepoIndexHeads(ctx, reg.ID, feed)
			if err != nil {
				t.Fatalf("read heads: %v", err)
			}
			if confirmed != "" {
				t.Fatalf("rejected completion mutated head to %q", confirmed)
			}
			stored, err := h.store.GetPublicationJob(ctx, job.ID)
			if err != nil {
				t.Fatalf("read job: %v", err)
			}
			if stored.State == PublicationStateSucceeded {
				t.Fatal("rejected completion succeeded the job")
			}
		})
	}
}

func TestTask45Fix2CompleteRepoIndexPublicationJobRollsBackHeadOnJobFailure(t *testing.T) {
	h, reg, job, worker, feed, object := fix2PrepareRepoJob(t)
	ctx := context.Background()
	if _, err := h.store.DB.Exec(`create trigger fix2_abort_head before insert on feed_created
		when new.topic like '%#head' begin select raise(abort, 'injected head write failure'); end`); err != nil {
		t.Fatalf("install head abort trigger: %v", err)
	}
	if err := h.store.CompleteRepoIndexPublicationJob(ctx, job.ID, worker, reg.ID, feed, object, h.now); err == nil {
		t.Fatal("expected head write failure")
	}
	confirmed, _, err := h.store.RepoIndexHeads(ctx, reg.ID, feed)
	if err != nil {
		t.Fatalf("read heads: %v", err)
	}
	if confirmed != "" {
		t.Fatalf("failed transaction confirmed head %q", confirmed)
	}
	stored, err := h.store.GetPublicationJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("read job: %v", err)
	}
	if stored.State != PublicationStateClaimed || stored.ClaimedBy != worker {
		t.Fatalf("failed transaction changed job: %+v", stored)
	}
}
