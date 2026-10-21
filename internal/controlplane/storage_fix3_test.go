package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
)

type repoIndexWrites struct {
	puts      int
	intended  int
	feed      int
	confirmed int
}

func repoIndexWriteCounts(t *testing.T, svc *Service) repoIndexWrites {
	t.Helper()
	heads, ok := svc.RepoIndex.Heads.(*memRepoIndexHeads)
	if !ok {
		t.Fatalf("RepoIndex.Heads = %T, want *memRepoIndexHeads", svc.RepoIndex.Heads)
	}
	intended, confirmed := heads.writeCounts()
	objs, ok := svc.RepoIndex.Documents.(*repoIndexObjectStore)
	if !ok {
		t.Fatalf("RepoIndex.Documents = %T, want *repoIndexObjectStore", svc.RepoIndex.Documents)
	}
	feeds, ok := svc.RepoIndex.Feeds.(*repoIndexFeedStore)
	if !ok {
		t.Fatalf("RepoIndex.Feeds = %T, want *repoIndexFeedStore", svc.RepoIndex.Feeds)
	}
	return repoIndexWrites{puts: objs.putCalls(), intended: intended, feed: feeds.updateCalls(), confirmed: confirmed}
}

func TestDedicatedRepositoryApproveFailurePersistsFailedIntentAndNewRetrySucceeds(t *testing.T) {
	svc, h, _, _, _, quotes := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("fix3-repo-retry-after-failure")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	calls := 0
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus {
		calls++
		if calls == 1 {
			return chainpkg.ReceiptReverted
		}
		return chainpkg.ReceiptSuccess
	}
	req := RepositoryCreateRequest{Name: "retry-repo", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"}
	if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); !errors.Is(err, ErrChainTransactionReverted) {
		t.Fatalf("first CreateRepository error = %v, want reverted", err)
	}
	var stage, reason string
	if err := h.store.DB.QueryRow(`select stage, coalesce(failure_reason,'') from repository_creates
		where registry_id=? and name=? order by id asc limit 1`, h.reg.ID, req.Name).Scan(&stage, &reason); err != nil {
		t.Fatalf("read failed intent: %v", err)
	}
	if stage != repositoryCreateStageFailed || reason == "" {
		t.Fatalf("failed intent stage=%q reason=%q, want failed with reason", stage, reason)
	}
	fresh := fix1RepoService(svc, h)
	repo, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req)
	if err != nil {
		t.Fatalf("retry CreateRepository: %v", err)
	}
	if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("retry repository = %+v", repo)
	}
	var rows, failed int
	if err := h.store.DB.QueryRow(`select count(*) from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := h.store.DB.QueryRow(`select count(*) from repository_creates where registry_id=? and name=? and stage='failed'`, h.reg.ID, req.Name).Scan(&failed); err != nil {
		t.Fatal(err)
	}
	if rows != 2 || failed != 1 {
		t.Fatalf("repository intents rows=%d failed=%d, want 2/1", rows, failed)
	}
	if h.txs.approveCalls != 2 || h.txs.createCalls != 1 || quotes.calls != 2 {
		t.Fatalf("retry calls approve=%d create=%d quotes=%d, want 2/1/2", h.txs.approveCalls, h.txs.createCalls, quotes.calls)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 3 {
		t.Fatalf("chain operations = %d, want failed approve + fresh approve/create", len(ops))
	}
}

func TestDedicatedRepositoryCreateFailurePersistsFailedIntentAndNewRetrySucceeds(t *testing.T) {
	svc, h, _, _, _, quotes := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("fix3-repo-retry-after-create-failure")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	calls := 0
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus {
		calls++
		if calls == 2 {
			return chainpkg.ReceiptReverted
		}
		return chainpkg.ReceiptSuccess
	}
	req := RepositoryCreateRequest{Name: "retry-create-repo", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"}
	if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); !errors.Is(err, ErrChainTransactionReverted) {
		t.Fatalf("first CreateRepository error = %v, want reverted create", err)
	}
	var stage, reason string
	if err := h.store.DB.QueryRow(`select stage, coalesce(failure_reason,'') from repository_creates
		where registry_id=? and name=? order by id asc limit 1`, h.reg.ID, req.Name).Scan(&stage, &reason); err != nil {
		t.Fatalf("read failed intent: %v", err)
	}
	if stage != repositoryCreateStageFailed || reason == "" {
		t.Fatalf("failed intent stage=%q reason=%q, want failed with reason", stage, reason)
	}
	fresh := fix1RepoService(svc, h)
	repo, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req)
	if err != nil {
		t.Fatalf("retry CreateRepository: %v", err)
	}
	if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("retry repository = %+v", repo)
	}
	var rows, failed int
	if err := h.store.DB.QueryRow(`select count(*) from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := h.store.DB.QueryRow(`select count(*) from repository_creates where registry_id=? and name=? and stage='failed'`, h.reg.ID, req.Name).Scan(&failed); err != nil {
		t.Fatal(err)
	}
	if rows != 2 || failed != 1 {
		t.Fatalf("repository intents rows=%d failed=%d, want 2/1", rows, failed)
	}
	if h.txs.approveCalls != 2 || h.txs.createCalls != 2 || quotes.calls != 2 {
		t.Fatalf("retry calls approve=%d create=%d quotes=%d, want 2/2/2", h.txs.approveCalls, h.txs.createCalls, quotes.calls)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 4 {
		t.Fatalf("chain operations = %d, want failed create pair + fresh approve/create", len(ops))
	}
}

func TestRepoNameClaimIsSingleWinnerAndLeaseRecoverable(t *testing.T) {
	_, h, _, _, _, _ := storageRepoHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	start := make(chan struct{})
	type result struct {
		claim RepoNameClaim
		err   error
	}
	results := make(chan result, 2)
	for _, kind := range []string{RepoNameClaimKindPush, RepoNameClaimKindPush} {
		go func(kind string) {
			<-start
			claim, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-race", kind, 0, now, time.Minute)
			results <- result{claim, err}
		}(kind)
	}
	close(start)
	var winner *RepoNameClaim
	claimed := 0
	for i := 0; i < 2; i++ {
		r := <-results
		switch {
		case r.err == nil:
			c := r.claim
			winner = &c
		case errors.Is(r.err, ErrRepoNameClaimed):
			claimed++
		default:
			t.Fatalf("acquire error = %v", r.err)
		}
	}
	if winner == nil || claimed != 1 {
		t.Fatalf("claim race winner=%v claimed=%d, want exactly one winner and one loser", winner, claimed)
	}
	if err := h.store.ReleaseRepoNameClaim(ctx, *winner, now.Add(time.Second)); err != nil {
		t.Fatalf("release winner: %v", err)
	}
	next, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-race", RepoNameClaimKindPush, 0, now.Add(2*time.Second), time.Minute)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	if next.Token == winner.Token {
		t.Fatal("released name reused the old owner token")
	}
	if err := h.store.ReleaseRepoNameClaim(ctx, next, now.Add(3*time.Second)); err != nil {
		t.Fatalf("release next: %v", err)
	}

	expired, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-stale", RepoNameClaimKindCreate, 11, now, time.Second)
	if err != nil {
		t.Fatalf("create owner claim: %v", err)
	}
	if err := h.store.ReleaseRepoNameClaim(ctx, expired, now.Add(2*time.Second)); !errors.Is(err, ErrRepoNameClaimLost) {
		t.Fatalf("expired owner release error = %v, want lost", err)
	}
	stolen, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-stale", RepoNameClaimKindPush, 0, now.Add(2*time.Second), time.Minute)
	if err != nil {
		t.Fatalf("stale claim recovery: %v", err)
	}
	if stolen.OwnerKind != RepoNameClaimKindPush || stolen.OwnerID != 0 {
		t.Fatalf("stale recovery claim = %+v", stolen)
	}
	wrong := stolen
	wrong.Token = "00000000000000000000000000000000"
	if err := h.store.RenewRepoNameClaim(ctx, wrong, now.Add(3*time.Second), time.Minute); !errors.Is(err, ErrRepoNameClaimLost) {
		t.Fatalf("wrong-token renewal error = %v, want lost", err)
	}
	if err := h.store.CompleteRepoNameClaim(ctx, wrong, now.Add(3*time.Second)); !errors.Is(err, ErrRepoNameClaimLost) {
		t.Fatalf("wrong-token completion error = %v, want lost", err)
	}
	wrong = stolen
	wrong.OwnerKind = RepoNameClaimKindCreate
	wrong.OwnerID = 99
	if err := h.store.ReleaseRepoNameClaim(ctx, wrong, now.Add(3*time.Second)); !errors.Is(err, ErrRepoNameClaimLost) {
		t.Fatalf("wrong-owner release error = %v, want lost", err)
	}
	if err := h.store.RenewRepoNameClaim(ctx, stolen, now.Add(3*time.Second), time.Minute); err != nil {
		t.Fatalf("exact owner renewal: %v", err)
	}
	if _, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-stale", RepoNameClaimKindCreate, 22, now.Add(62*time.Second), time.Minute); !errors.Is(err, ErrRepoNameClaimed) {
		t.Fatalf("steal before renewed expiry error = %v, want claimed", err)
	}
	if err := h.store.CompleteRepoNameClaim(ctx, stolen, now.Add(4*time.Second)); err != nil {
		t.Fatalf("exact owner completion: %v", err)
	}
}

func TestRepoNameClaimCreateOwnerRecoversSameToken(t *testing.T) {
	_, h, _, _, _, _ := storageRepoHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	first, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-recover", RepoNameClaimKindCreate, 42, now, time.Minute)
	if err != nil {
		t.Fatalf("first create claim: %v", err)
	}
	second, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-recover", RepoNameClaimKindCreate, 42, now.Add(30*time.Second), time.Minute)
	if err != nil {
		t.Fatalf("recover create claim: %v", err)
	}
	if second.Token != first.Token || !second.LeaseExpiresAt.After(first.LeaseExpiresAt) {
		t.Fatalf("recovered claim = %+v, want same token and extended lease from %+v", second, first)
	}
	if _, err := h.store.AcquireRepoNameClaim(ctx, h.reg.ID, "claim-recover", RepoNameClaimKindCreate, 43, now.Add(30*time.Second), time.Minute); !errors.Is(err, ErrRepoNameClaimed) {
		t.Fatalf("different create owner error = %v, want claimed", err)
	}
}

func independentRepoIndexWriter(svc *Service, h *chainExecutorHarness) *RepoIndexWriter {
	return &RepoIndexWriter{
		Documents: svc.RepoIndex.Documents, Feeds: svc.RepoIndex.Feeds, Resolve: svc.RepoIndex.Resolve,
		Heads: svc.RepoIndex.Heads, MaxRepos: svc.RepoIndex.MaxRepos, Now: svc.RepoIndex.Now,
		Reservations: h.store, NameClaims: h.store,
	}
}

func TestIndependentRepoIndexWritersShareOneDurableNameClaim(t *testing.T) {
	svc, h, objs, feeds, management, _ := storageRepoHarness(t)
	ctx := context.Background()
	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	makeWriter := func() *RepoIndexWriter {
		return &RepoIndexWriter{
			Documents: objs, Feeds: feeds, Resolve: feeds, Heads: svc.RepoIndex.Heads,
			Reservations: h.store, NameClaims: h.store, MaxRepos: 10,
			Now: svc.RepoIndex.Now,
		}
	}
	first, second := makeWriter(), makeWriter()
	release := make(chan struct{})
	var arrived int32
	barrier := func() {
		if atomic.AddInt32(&arrived, 1) == 2 {
			close(release)
		}
		<-release
	}
	first.AfterNameCheck = barrier
	second.AfterNameCheck = barrier

	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, writer := range []*RepoIndexWriter{first, second} {
		go func(w *RepoIndexWriter) {
			<-start
			errs <- w.EnsureRepo(ctx, pushReg, "single-winner", spec.RepoIndexStampManagement)
		}(writer)
	}
	close(start)
	var successes, reserved int
	for i := 0; i < 2; i++ {
		err := <-errs
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrRepoNameReserved):
			reserved++
		default:
			t.Fatalf("EnsureRepo error = %v", err)
		}
	}
	if successes != 1 || reserved != 1 {
		t.Fatalf("writer race successes=%d reserved=%d, want exactly one each", successes, reserved)
	}
	if count := repoIndexWriteCounts(t, svc); count != (repoIndexWrites{puts: 1, intended: 1, feed: 1, confirmed: 1}) {
		t.Fatalf("writer race index writes = %+v, want exactly one publication", count)
	}
	var claims int
	if err := h.store.DB.QueryRow(`select count(*) from repo_name_claims where registry_id=? and name=?`, h.reg.ID, "single-winner").Scan(&claims); err != nil {
		t.Fatal(err)
	}
	if claims != 0 {
		t.Fatalf("name claims after winner release = %d, want 0", claims)
	}
}
