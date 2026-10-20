package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
)

func (h *provisioningHarness) registryForTest(t *testing.T, id int64) Registry {
	t.Helper()
	reg, err := h.store.FindRegistryByID(context.Background(), id)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	return reg
}

func bootstrapJobKinds(t *testing.T, store *Store, registryID int64) map[string]PublicationJob {
	t.Helper()
	jobs, err := store.listJobsForRegistry(context.Background(), registryID)
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	out := make(map[string]PublicationJob, len(jobs))
	for _, job := range jobs {
		out[job.Kind] = job
	}
	return out
}

func TestTask45Fix1LifecycleEnqueuesCanonicalRepoIndexJob(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "repoindex")
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run worker: %v", err)
	}
	var feedCreated int
	if err := h.store.DB.QueryRow(`select count(*) from feed_created where registry_id = ?`, reg.ID).Scan(&feedCreated); err != nil {
		t.Fatalf("count feed_created: %v", err)
	}
	if feedCreated != 0 {
		t.Fatalf("bootstrap created %d empty feed_created rows", feedCreated)
	}
	jobs := bootstrapJobKinds(t, h.store, reg.ID)
	for _, kind := range []string{PublicationKindAuth, PublicationKindStamp, "repo-index"} {
		job, ok := jobs[kind]
		if !ok {
			t.Fatalf("missing canonical bootstrap job %q; jobs=%v", kind, jobs)
		}
		if job.State != PublicationStatePending {
			t.Fatalf("%s job state = %q, want pending", kind, job.State)
		}
	}
	var doc spec.RepoIndexDocument
	if err := json.Unmarshal(jobs["repo-index"].PayloadJSON, &doc); err != nil {
		t.Fatalf("decode repo-index payload: %v", err)
	}
	if doc.Version != 1 || doc.Registry != reg.Host || doc.Repos == nil || len(doc.Repos) != 0 {
		t.Fatalf("repo-index payload = %+v, want canonical empty v1 document for %q", doc, reg.Host)
	}
	if got := jobs["repo-index"].PayloadJSON; string(got) != `{"version":1,"registry":"`+reg.Host+`","repos":{}}` {
		t.Fatalf("repo-index payload is not canonical: %s", got)
	}

	rec, err := h.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.Lease = time.Minute
	if err := rec.RunOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateReady {
		t.Fatalf("registry state = %q, want ready after all three jobs", got)
	}
	for kind, job := range bootstrapJobKinds(t, h.store, reg.ID) {
		if job.State != PublicationStateSucceeded {
			t.Fatalf("%s job state = %q, want succeeded", kind, job.State)
		}
	}
	feed := spec.RepoIndexFeedRef(reg.FeedOwnerAddress)
	feedStore := h.service.Publisher.Feeds.(*MemoryRegistryFeedStore)
	feedStore.mu.Lock()
	ref := feedStore.Feeds[feed]
	feedStore.mu.Unlock()
	if ref == "" {
		t.Fatalf("repo-index feed %s was not published", feed)
	}
	confirmed, intended, err := h.store.RepoIndexHeads(context.Background(), reg.ID, feed)
	if err != nil {
		t.Fatalf("read repo-index heads: %v", err)
	}
	if confirmed != ref || intended != "" {
		t.Fatalf("repo-index heads = confirmed %q intended %q, want %q/empty", confirmed, intended, ref)
	}
}

func TestTask45Fix1ReadinessRequiresAllThreeDistinctKindsSucceeded(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "readiness")
	advanceLifecycleToPublishing(t, h.store, reg.ID, "readiness")
	ctx := context.Background()
	now := timeToNanos(h.now)
	if _, err := h.store.DB.ExecContext(ctx, `update registry_publication_jobs
		set state = 'succeeded', object_ref = 'object-' || kind, feed_ref = 'feed://owner/' || kind,
			claimed_until = null, claimed_by = '', last_error = '', completed_at = ?
		where registry_id = ? and kind in (?, ?)`,
		now, reg.ID, PublicationKindAuth, PublicationKindStamp); err != nil {
		t.Fatalf("mark auth/stamp succeeded: %v", err)
	}
	done, err := h.store.RegistryProvisioningJobsComplete(ctx, reg.ID)
	if err != nil {
		t.Fatalf("readiness: %v", err)
	}
	if done {
		t.Fatal("readiness accepted two succeeded jobs while repo-index was pending")
	}
	if _, err := h.store.DB.ExecContext(ctx, `update registry_publication_jobs
		set state = 'succeeded', object_ref = 'object-repo', feed_ref = 'feed://owner/repo',
			claimed_until = null, claimed_by = '', last_error = '', completed_at = ?
		where registry_id = ? and kind = ?`, now, reg.ID, PublicationKindRepoIndex); err != nil {
		t.Fatalf("mark repo-index succeeded: %v", err)
	}
	done, err = h.store.RegistryProvisioningJobsComplete(ctx, reg.ID)
	if err != nil {
		t.Fatalf("readiness after all three: %v", err)
	}
	if !done {
		t.Fatal("readiness rejected three succeeded canonical jobs")
	}
	rec := &Reconciler{}
	if _, err := rec.feedRefForJob(reg, "unknown"); err == nil {
		t.Fatal("feedRefForJob accepted an unknown kind")
	}
}

func TestTask45Fix1FundingRequiresMaximumSignedFeeExposure(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "feecap")
	h.funding.set(big.NewInt(1000), big.NewInt(100000))
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run worker: %v", err)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateAwaitingFunds {
		t.Fatalf("state = %q, want awaiting_funds at 100000 wei (max exposure 142000)", got)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 {
		t.Fatalf("underfunded fee-cap registry spent: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
}

func TestTask45Fix1CommitRevalidatesOwnerOnIdempotentReplay(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "ownerreplay")
	committed, _ := advanceLifecycleToPublishing(t, h.store, reg.ID, "owner-replay")
	wrong := chainpkg.BatchCreated{
		BatchID:     testBatchID("owner-replay"),
		Owner:       common.HexToAddress("0x4444444444444444444444444444444444444444"),
		Depth:       20,
		BucketDepth: chainpkg.BucketDepth,
		Immutable:   true,
	}
	_, err := h.store.CommitPurchasedBatch(context.Background(), LifecycleClaim{
		RegistryID: committed.ID, State: LifecycleStatePublishing,
	}, &wrong, h.now.Add(time.Minute))
	if !errors.Is(err, ErrLifecyclePurchase) {
		t.Fatalf("idempotent replay with wrong owner = %v, want ErrLifecyclePurchase", err)
	}
}

func TestTask45Fix1PublicationRetryRestoresFailedAndCancelledJobs(t *testing.T) {
	h := newProvisioningHarness(t)
	created := h.createRegistry(t)
	reg := created.Registry
	h.reconciler.MaxAttempts = 1
	h.feeds.fail(stampPolicyFeedRef(reg))
	h.runOnce(t)

	failed := h.registryForTest(t, reg.ID)
	if failed.ProvisioningState != LifecycleStateFailed {
		t.Fatalf("state after terminal stamp failure = %q, want failed", failed.ProvisioningState)
	}
	before := bootstrapJobKinds(t, h.store, reg.ID)
	authBefore := before[PublicationKindAuth]
	if authBefore.State != PublicationStateSucceeded || authBefore.ObjectRef == "" || authBefore.FeedRef == "" {
		t.Fatalf("auth job was not preserved as verified: %+v", authBefore)
	}

	h.feeds.allow(stampPolicyFeedRef(reg))
	if err := h.store.RetryRegistryLifecycle(context.Background(), reg.ID); err != nil {
		t.Fatalf("retry lifecycle: %v", err)
	}
	restored := bootstrapJobKinds(t, h.store, reg.ID)
	if got := restored[PublicationKindAuth]; got.State != PublicationStateSucceeded || got.ObjectRef != authBefore.ObjectRef || got.FeedRef != authBefore.FeedRef {
		t.Fatalf("succeeded auth job changed on retry: before=%+v after=%+v", authBefore, got)
	}
	for _, kind := range []string{PublicationKindStamp, "repo-index"} {
		if got := restored[kind].State; got != PublicationStatePending {
			t.Fatalf("%s job state after retry = %q, want pending", kind, got)
		}
	}

	h.runOnce(t)
	if got := h.registryForTest(t, reg.ID).ProvisioningState; got != LifecycleStateReady {
		t.Fatalf("state after retry publication = %q, want ready", got)
	}
	for kind, job := range bootstrapJobKinds(t, h.store, reg.ID) {
		if job.State != PublicationStateSucceeded {
			t.Fatalf("%s job state after retry = %q, want succeeded", kind, job.State)
		}
	}
}

func TestTask45Fix1ClaimExcludesTerminalFailedAndReady(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "terminalclaim")
	claim, ok, err := h.store.ClaimLifecycleRegistry(context.Background(), h.now, time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if err := h.store.FailRegistryLifecycle(context.Background(), claim, LifecycleStateCreated, "terminal", true); err != nil {
		t.Fatalf("fail lifecycle: %v", err)
	}
	h.advance(2 * time.Minute)
	if _, ok, err := h.store.ClaimLifecycleRegistry(context.Background(), h.now, time.Minute); err != nil || ok {
		t.Fatalf("failed registry was claimable: ok=%v err=%v", ok, err)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateFailed {
		t.Fatalf("failed registry state = %q", got)
	}
}

type task45StealingFunding struct {
	inner *lifecycleFunding
	steal func()
	mu    sync.Mutex
	calls int
}

func (f *task45StealingFunding) Balances(ctx context.Context, owner common.Address) (chainpkg.Balances, error) {
	b, err := f.inner.Balances(ctx, owner)
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()
	if call == 2 && f.steal != nil {
		f.steal()
	}
	return b, err
}

func TestTask45Fix1StaleWorkerAfterFundingCannotInvokeExecutor(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "stalefunding")
	h.funding.set(big.NewInt(1000), big.NewInt(1_000_000))
	steal := func() {
		if _, err := h.store.DB.Exec(`update registries set lifecycle_updated_at = ? where id = ?`,
			h.now.Add(time.Second).UTC().Format(time.RFC3339Nano), reg.ID); err != nil {
			t.Fatalf("steal claim: %v", err)
		}
	}
	h.worker.Funding = &task45StealingFunding{inner: h.funding, steal: steal}
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run worker: %v", err)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 {
		t.Fatalf("stale worker invoked executor: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
	if h.network.broadcastCalls != 0 {
		t.Fatalf("stale worker broadcast %d transactions", h.network.broadcastCalls)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateBuying {
		t.Fatalf("state = %q, want buying", got)
	}
}

func TestTask45Fix1ExecutorFenceBlocksImmediatelyBeforeBroadcast(t *testing.T) {
	h := newChainExecutorHarness(t)
	fenceCalls := 0
	fence := func(context.Context) error {
		fenceCalls++
		if fenceCalls >= 2 {
			return ErrLifecycleClaimLost
		}
		return nil
	}
	_, err := h.exec.ExecuteApproveFenced(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender:   testPostageContract,
		Amount:    big.NewInt(7),
		GasLimit:  21000,
		GasFeeCap: big.NewInt(2),
		GasTipCap: big.NewInt(1),
	}, fence)
	if !errors.Is(err, ErrLifecycleClaimLost) {
		t.Fatalf("fenced approve error = %v, want ErrLifecycleClaimLost", err)
	}
	if h.network.broadcastCalls != 0 {
		t.Fatalf("fence loss still broadcast %d transactions", h.network.broadcastCalls)
	}
}

func TestTask45Fix1ExecutorFenceBlocksPersistedReplay(t *testing.T) {
	h := newChainExecutorHarness(t)
	fenceErr := errors.New("lease stolen")
	_, err := h.exec.ExecuteApproveFenced(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender:   testPostageContract,
		Amount:    big.NewInt(7),
		GasLimit:  21000,
		GasFeeCap: big.NewInt(2),
		GasTipCap: big.NewInt(1),
	}, func(context.Context) error { return fenceErr })
	if !errors.Is(err, fenceErr) {
		t.Fatalf("fenced approve error = %v, want %v", err, fenceErr)
	}
	if h.txs.approveCalls != 0 || h.network.broadcastCalls != 0 {
		t.Fatalf("fence loss signed=%d broadcast=%d", h.txs.approveCalls, h.network.broadcastCalls)
	}
}
