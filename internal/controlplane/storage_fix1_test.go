package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
)

func TestMigration22StorageOperationTables(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	for _, table := range []string{"storage_topups", "repository_creates"} {
		if got := sqliteObjectCount(t, db, "table", table); got != 1 {
			t.Fatalf("table %s count = %d, want 1", table, got)
		}
	}
	for _, index := range []string{"idx_storage_topups_active", "idx_repository_creates_active"} {
		if got := sqliteObjectCount(t, db, "index", index); got != 1 {
			t.Fatalf("index %s count = %d, want 1", index, got)
		}
	}
}

func fix1TopUpService(h *chainExecutorHarness, quotes *storageQuoteSource, funding *storageFunding, now func() time.Time) *Service {
	return &Service{
		Store: h.store, ChainExecutor: h.exec, TopUpQuotes: quotes, Funding: funding,
		BlockTime: 12 * time.Second, StorageNow: now,
	}
}

func fix1RepoService(base *Service, h *chainExecutorHarness) *Service {
	return &Service{
		Store: h.store, ChainExecutor: h.exec, RepoIndex: base.RepoIndex,
		Quotes: base.Quotes, Funding: base.Funding, BlockTime: base.BlockTime,
		StorageNow: base.StorageNow,
	}
}

func TestDedicatedRepositoryPreflightsDependenciesAndDurationBeforeReservation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Service)
	}{
		{"nil repo index", func(s *Service) { s.RepoIndex = nil }},
		{"typed nil quotes", func(s *Service) { var q *storageLifecycleQuotes; s.Quotes = q }},
		{"typed nil funding", func(s *Service) { var f *storageFunding; s.Funding = f }},
		{"typed nil chain executor", func(s *Service) { var e *ChainExecutor; s.ChainExecutor = e }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, _, _, _, quotes := storageRepoHarness(t)
			tc.configure(svc)
			_, err := svc.CreateRepository(context.Background(), h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
				Name: "preflight", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
			})
			if !errors.Is(err, ErrStorageNotConfigured) {
				t.Fatalf("error = %v, want not configured", err)
			}
			var intents, claims int
			_ = h.store.DB.QueryRow(`select count(*) from repository_creates`).Scan(&intents)
			_ = h.store.DB.QueryRow(`select count(*) from repo_name_claims`).Scan(&claims)
			if intents != 0 || claims != 0 || quotes.calls != 0 {
				t.Fatalf("preflight mutated state: intents=%d claims=%d quotes=%d", intents, claims, quotes.calls)
			}
		})
	}

	t.Run("duration overflow", func(t *testing.T) {
		svc, h, _, _, _, quotes := storageRepoHarness(t)
		_, err := svc.CreateRepository(context.Background(), h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
			Name: "overflow-duration", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: int(^uint(0) >> 1), Redundancy: "none",
		})
		if !errors.Is(err, ErrStorageInvalid) {
			t.Fatalf("error = %v, want invalid", err)
		}
		var intents, claims int
		_ = h.store.DB.QueryRow(`select count(*) from repository_creates`).Scan(&intents)
		_ = h.store.DB.QueryRow(`select count(*) from repo_name_claims`).Scan(&claims)
		if intents != 0 || claims != 0 || quotes.calls != 0 {
			t.Fatalf("overflow mutated or quoted: intents=%d claims=%d quotes=%d", intents, claims, quotes.calls)
		}
	})
}

func TestStartTopUpResumesDurableIntentAfterCrash(t *testing.T) {
	errCrash := errors.New("injected crash")
	now := func() time.Time { return time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC) }
	cases := []struct {
		name    string
		hook    func(*Service) *func() error
		blocked bool
	}{
		{"after intent", func(s *Service) *func() error { return &s.StorageAfterTopUpPersist }, false},
		{"after approve reservation", func(s *Service) *func() error { return &s.StorageAfterTopUpApproveReserve }, true},
		{"after approve receipt", func(s *Service) *func() error { return &s.StorageAfterTopUpApprove }, false},
		{"after topup reservation", func(s *Service) *func() error { return &s.StorageAfterTopUpTopUpReserve }, true},
		{"after topup receipt", func(s *Service) *func() error { return &s.StorageAfterTopUpConfirm }, false},
		{"after expiry intent", func(s *Service) *func() error { return &s.StorageAfterTopUpExpiry }, false},
		{"after expiry applied", func(s *Service) *func() error { return &s.StorageAfterTopUpExpiryApplied }, false},
		{"after completion", func(s *Service) *func() error { return &s.StorageAfterTopUpCompleted }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, batch, quotes, funding := storageTopUpHarness(t)
			hook := tc.hook(svc)
			*hook = func() error { return errCrash }
			ctx := context.Background()
			batchHex := hex.EncodeToString(batch[:])
			if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, errCrash) {
				t.Fatalf("first StartTopUp error = %v, want injected crash", err)
			}
			*hook = nil
			estimates := h.network.estimateCalls
			if tc.name == "after topup receipt" {
				h.network.estimateErr = errors.New("replay must not estimate")
			}
			var beforeApprove, beforeTopUp int64
			if err := h.store.DB.QueryRow(`select coalesce(approve_operation_id,0), coalesce(topup_operation_id,0) from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&beforeApprove, &beforeTopUp); err != nil {
				t.Fatalf("read pre-crash bindings: %v", err)
			}
			var interveningID int64
			intervening, ierr := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
			if tc.blocked {
				if !errors.Is(ierr, ErrChainOperationActive) {
					t.Fatalf("intervening approve error = %v, want active-operation block", ierr)
				}
			} else {
				if ierr != nil {
					t.Fatalf("intervening approve: %v", ierr)
				}
				interveningID = intervening.ID
			}

			fresh := fix1TopUpService(h, quotes, funding, now)
			op, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
			if err != nil {
				t.Fatalf("resume StartTopUp: %v", err)
			}
			if op.State != "succeeded" {
				t.Fatalf("resumed operation = %+v", op)
			}
			if tc.name == "after topup receipt" && h.network.estimateCalls != estimates {
				t.Fatalf("topUp replay re-estimated: %d -> %d", estimates, h.network.estimateCalls)
			}
			wantApprove := 2
			if tc.blocked {
				wantApprove = 1
			}
			if quotes.calls != 1 || h.txs.approveCalls != wantApprove || h.txs.topUpCalls != 1 {
				t.Fatalf("replayed work: quotes=%d approve=%d topup=%d, want quotes=1 approve=%d topup=1", quotes.calls, h.txs.approveCalls, h.txs.topUpCalls, wantApprove)
			}
			if interveningID != 0 && op.ID == interveningID {
				t.Fatalf("resume returned the intervening operation %d", interveningID)
			}
			var ops int
			if err := h.store.DB.QueryRow(`select count(*) from chain_operations where registry_id=?`, h.reg.ID).Scan(&ops); err != nil {
				t.Fatalf("count operations: %v", err)
			}
			wantOps := 2
			if !tc.blocked {
				wantOps = 3
			}
			if ops != wantOps {
				t.Fatalf("chain operations = %d, want %d (original pair plus the allowed intervening attempt)", ops, wantOps)
			}
			var afterApprove, afterTopUp int64
			if err := h.store.DB.QueryRow(`select coalesce(approve_operation_id,0), coalesce(topup_operation_id,0) from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&afterApprove, &afterTopUp); err != nil {
				t.Fatalf("read final bindings: %v", err)
			}
			if beforeApprove > 0 && afterApprove != beforeApprove {
				t.Fatalf("approve binding changed %d -> %d across intervening work", beforeApprove, afterApprove)
			}
			if beforeTopUp > 0 && afterTopUp != beforeTopUp {
				t.Fatalf("topup binding changed %d -> %d across intervening work", beforeTopUp, afterTopUp)
			}
			if afterApprove <= 0 || afterTopUp <= afterApprove {
				t.Fatalf("final exact bindings approve=%d topup=%d", afterApprove, afterTopUp)
			}
			var stage, expires string
			if err := h.store.DB.QueryRow(`select stage from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&stage); err != nil {
				t.Fatalf("read topup: %v", err)
			}
			if stage != storageTopUpStageCompleted {
				t.Fatalf("topup stage = %q, want completed", stage)
			}
			if err := h.store.DB.QueryRow(`select coalesce(expires_at,'') from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&expires); err != nil {
				t.Fatalf("read expiry: %v", err)
			}
			want := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
			if expires != want {
				t.Fatalf("expiry = %q, want cumulative %q", expires, want)
			}
		})
	}
}

func TestStartTopUpGasOverflowFailsBeforeChainWrite(t *testing.T) {
	svc, h, batch, quotes, _ := storageTopUpHarness(t)
	quotes.pricing.ApproveGas = math.MaxUint64
	quotes.pricing.TopUpGas = 1
	ctx := context.Background()
	if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, hex.EncodeToString(batch[:]), TopUpStartRequest{Days: 30}); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatalf("overflow error = %v, want unavailable", err)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	var intents int
	_ = h.store.DB.QueryRow(`select count(*) from storage_topups where registry_id=?`, h.reg.ID).Scan(&intents)
	if len(ops) != 0 || h.txs.approveCalls != 0 || h.txs.topUpCalls != 0 || intents != 0 {
		t.Fatalf("overflow wrote state: ops=%d approve=%d topup=%d intents=%d", len(ops), h.txs.approveCalls, h.txs.topUpCalls, intents)
	}
}

func TestCreateDedicatedRepositoryResumesDurableIntentAfterCrash(t *testing.T) {
	errCrash := errors.New("injected crash")
	cases := []struct {
		name    string
		hook    func(*Service) *func() error
		blocked bool
	}{
		{"after reserve", func(s *Service) *func() error { return &s.StorageAfterRepoReserve }, false},
		{"after quote", func(s *Service) *func() error { return &s.StorageAfterRepoQuote }, false},
		{"after approve reservation", func(s *Service) *func() error { return &s.StorageAfterRepoApproveReserve }, true},
		{"after approve receipt", func(s *Service) *func() error { return &s.StorageAfterRepoApprove }, false},
		{"after create reservation", func(s *Service) *func() error { return &s.StorageAfterRepoCreateReserve }, true},
		{"after create receipt", func(s *Service) *func() error { return &s.StorageAfterRepoCreate }, false},
		{"after batch persistence", func(s *Service) *func() error { return &s.StorageAfterRepoBatch }, false},
		{"after index publication", func(s *Service) *func() error { return &s.StorageAfterRepoIndex }, false},
		{"after completion", func(s *Service) *func() error { return &s.StorageAfterRepoCompleted }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, objs, feeds, management, quotes := storageRepoHarness(t)
			dedicated := testBatchID("fix1-dedicated-" + tc.name)
			h.decoder.created = chainpkg.BatchCreated{
				BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
				Depth: 20, BucketDepth: 16, Immutable: true,
			}
			h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			hook := tc.hook(svc)
			*hook = func() error { return errCrash }
			ctx := context.Background()
			req := RepositoryCreateRequest{Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"}
			if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); err == nil {
				t.Fatal("first CreateRepository succeeded, want injected crash")
			}
			*hook = nil
			estimates := h.network.estimateCalls
			if tc.name == "after create receipt" {
				h.network.estimateErr = errors.New("replay must not estimate")
			}
			var beforeApprove, beforeCreate int64
			if err := h.store.DB.QueryRow(`select coalesce(approve_operation_id,0), coalesce(create_operation_id,0) from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&beforeApprove, &beforeCreate); err != nil {
				t.Fatalf("read pre-crash bindings: %v", err)
			}
			intervening, ierr := h.exec.ExecuteTopUp(ctx, h.reg.ID, TopUpRequest{BatchID: testBatchID("intervening-" + tc.name), AmountPerChunk: bigFromInt(1)})
			if tc.blocked {
				if !errors.Is(ierr, ErrChainOperationActive) {
					t.Fatalf("intervening topup error = %v, want active-operation block", ierr)
				}
			} else if ierr != nil {
				t.Fatalf("intervening topup: %v", ierr)
			} else if intervening.ID <= 0 {
				t.Fatal("intervening topup did not persist an operation")
			}

			fresh := fix1RepoService(svc, h)
			repo, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req)
			if err != nil {
				t.Fatalf("resume CreateRepository: %v", err)
			}
			if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
				t.Fatalf("resumed repository = %+v", repo)
			}
			if tc.name == "after create receipt" && h.network.estimateCalls != estimates {
				t.Fatalf("createBatch replay re-estimated: %d -> %d", estimates, h.network.estimateCalls)
			}
			wantTopUpCalls := 1
			if tc.blocked {
				wantTopUpCalls = 0
			}
			if quotes.calls != 1 || h.txs.approveCalls != 1 || h.txs.createCalls != 1 || h.txs.topUpCalls != wantTopUpCalls {
				t.Fatalf("replayed purchase: quotes=%d approve=%d create=%d topup=%d, want 1/1/1/%d", quotes.calls, h.txs.approveCalls, h.txs.createCalls, h.txs.topUpCalls, wantTopUpCalls)
			}
			if objs.putCalls() != 1 || feeds.updateCalls() != 1 {
				t.Fatalf("index writes = %d/%d, want 1/1", objs.putCalls(), feeds.updateCalls())
			}
			heads := svc.RepoIndex.Heads.(*memRepoIndexHeads)
			if intended, confirmed := heads.writeCounts(); intended != 1 || confirmed != 1 {
				t.Fatalf("head writes intended=%d confirmed=%d, want 1/1", intended, confirmed)
			}
			var ops, batches int
			if err := h.store.DB.QueryRow(`select count(*) from chain_operations where registry_id=?`, h.reg.ID).Scan(&ops); err != nil {
				t.Fatalf("count operations: %v", err)
			}
			if err := h.store.DB.QueryRow(`select count(*) from stamp_batches where registry_id=?`, h.reg.ID).Scan(&batches); err != nil {
				t.Fatalf("count batches: %v", err)
			}
			wantOps := 2
			if !tc.blocked {
				wantOps = 3
			}
			if ops != wantOps || batches != 2 {
				t.Fatalf("writes ops=%d stamp_batches=%d, want %d/2", ops, batches, wantOps)
			}
			var stage, batchID []byte
			var afterApprove, afterCreate int64
			if err := h.store.DB.QueryRow(`select stage, batch_id, coalesce(approve_operation_id,0), coalesce(create_operation_id,0) from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&stage, &batchID, &afterApprove, &afterCreate); err != nil {
				t.Fatalf("read repository intent: %v", err)
			}
			if beforeApprove > 0 && afterApprove != beforeApprove {
				t.Fatalf("approve binding changed %d -> %d across intervening work", beforeApprove, afterApprove)
			}
			if beforeCreate > 0 && afterCreate != beforeCreate {
				t.Fatalf("create binding changed %d -> %d across intervening work", beforeCreate, afterCreate)
			}
			if afterApprove <= 0 || afterCreate <= afterApprove {
				t.Fatalf("final exact bindings approve=%d create=%d", afterApprove, afterCreate)
			}
			if string(stage) != repositoryCreateStageCompleted || string(batchID) != string(dedicated[:]) {
				t.Fatalf("intent stage=%q batch=%x", stage, batchID)
			}
			doc := readRepoIndex(t, objs, feeds, Registry{
				ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
			})
			if doc.Repos[req.Name].Stamp != hex.EncodeToString(dedicated[:]) {
				t.Fatalf("index stamp = %q", doc.Repos[req.Name].Stamp)
			}
		})
	}
}

func TestCreateDedicatedRepositoryPushWinsBoundaryNeverPurchases(t *testing.T) {
	svc, h, objs, feeds, management, quotes := storageRepoHarness(t)
	ctx := context.Background()
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	objs.beforePut = func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	independent := independentRepoIndexWriter(svc, h)
	pushDone := make(chan error, 1)
	go func() {
		pushDone <- independent.EnsureRepo(ctx, pushReg, "team-private", spec.RepoIndexStampManagement)
	}()
	select {
	case err := <-pushDone:
		t.Fatalf("first push returned before its document put: %v", err)
	case <-entered:
	}

	createDone := make(chan error, 1)
	go func() {
		_, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
			Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
		})
		createDone <- err
	}()
	select {
	case err := <-createDone:
		if !errors.Is(err, ErrStorageConflict) {
			t.Fatalf("creator error = %v, want conflict while first push owns the claim", err)
		}
	case <-time.After(time.Second):
		t.Fatal("creator did not fail fast while the push owned the durable claim")
	}
	close(release)
	if err := <-pushDone; err != nil {
		t.Fatalf("first push: %v", err)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 || quotes.calls != 0 {
		t.Fatalf("occupied name purchased: approve=%d create=%d quote=%d", h.txs.approveCalls, h.txs.createCalls, quotes.calls)
	}
	if objs.putCalls() != 1 || feeds.updateCalls() != 1 {
		t.Fatalf("index writes = %d/%d, want only the winning push", objs.putCalls(), feeds.updateCalls())
	}
	heads := svc.RepoIndex.Heads.(*memRepoIndexHeads)
	if intended, confirmed := heads.writeCounts(); intended != 1 || confirmed != 1 {
		t.Fatalf("head writes intended=%d confirmed=%d, want 1/1", intended, confirmed)
	}
	doc := readRepoIndex(t, objs, feeds, Registry{
		ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
	})
	if doc.Repos["team-private"].Stamp != spec.RepoIndexStampManagement {
		t.Fatalf("index stamp = %q, want management", doc.Repos["team-private"].Stamp)
	}
	fresh := fix1RepoService(svc, h)
	if _, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
		Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	}); !errors.Is(err, ErrStorageConflict) {
		t.Fatalf("retry after winning push error = %v, want conflict", err)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 || quotes.calls != 0 {
		t.Fatalf("retry after winning push purchased: approve=%d create=%d quote=%d", h.txs.approveCalls, h.txs.createCalls, quotes.calls)
	}
}

func TestCreateDedicatedRepositoryCreatorWinsBoundaryPublishesBoundBatch(t *testing.T) {
	svc, h, objs, feeds, management, _ := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("fix1-creator-wins")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	entered := make(chan struct{})
	release := make(chan struct{})
	svc.StorageAfterRepoReserve = func() error {
		close(entered)
		<-release
		return nil
	}
	createDone := make(chan error, 1)
	var repo Repository
	go func() {
		var err error
		repo, err = svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
			Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
		})
		createDone <- err
	}()
	<-entered

	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	independent := independentRepoIndexWriter(svc, h)
	pushDone := make(chan error, 1)
	go func() {
		pushDone <- independent.EnsureRepo(ctx, pushReg, "team-private", spec.RepoIndexStampManagement)
	}()
	select {
	case err := <-pushDone:
		if !errors.Is(err, ErrRepoNameReserved) {
			t.Fatalf("push error = %v, want ErrRepoNameReserved while creator owns the claim", err)
		}
	case <-time.After(time.Second):
		t.Fatal("push did not fail fast while the creator owned the durable claim")
	}
	close(release)
	if err := <-createDone; err != nil {
		t.Fatalf("creator: %v", err)
	}
	if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("creator batch = %+v, want purchased batch", repo.BatchID)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 || objs.putCalls() != 1 || feeds.updateCalls() != 1 {
		t.Fatalf("writes approve=%d create=%d puts=%d feeds=%d, want exactly one purchase/index", h.txs.approveCalls, h.txs.createCalls, objs.putCalls(), feeds.updateCalls())
	}
	heads := svc.RepoIndex.Heads.(*memRepoIndexHeads)
	if intended, confirmed := heads.writeCounts(); intended != 1 || confirmed != 1 {
		t.Fatalf("head writes intended=%d confirmed=%d, want 1/1", intended, confirmed)
	}
	doc := readRepoIndex(t, objs, feeds, Registry{
		ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
	})
	if doc.Repos["team-private"].Stamp != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("index stamp = %q, want purchased batch", doc.Repos["team-private"].Stamp)
	}
}

func TestCreateDedicatedRepositoryStaleIntentDoesNotPurchaseAfterPush(t *testing.T) {
	svc, h, _, _, management, quotes := storageRepoHarness(t)
	ctx := context.Background()
	req := RepositoryCreateRequest{
		Name: "stale-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	}
	if _, err := h.store.CreateOrResumeRepositoryCreate(ctx, RepositoryCreate{
		RegistryID: h.reg.ID, Name: req.Name, Mode: req.Mode, Stage: repositoryCreateStageReserved,
		SizeBytes: req.SizeBytes, DurationDays: req.DurationDays, Redundancy: req.Redundancy,
	}, svc.storageNow()); err != nil {
		t.Fatalf("seed stale intent: %v", err)
	}
	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	if err := independentRepoIndexWriter(svc, h).EnsureRepo(ctx, pushReg, req.Name, spec.RepoIndexStampManagement); err != nil {
		t.Fatalf("winning push: %v", err)
	}
	if _, err := fix1RepoService(svc, h).CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); !errors.Is(err, ErrStorageConflict) {
		t.Fatalf("retry stale intent error = %v, want conflict", err)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 || quotes.calls != 0 {
		t.Fatalf("stale intent purchased after push: approve=%d create=%d quote=%d", h.txs.approveCalls, h.txs.createCalls, quotes.calls)
	}
}

func TestCreateDedicatedRepositoryFeedFailureRepairsWithoutRepurchase(t *testing.T) {
	svc, h, objs, feeds, management, quotes := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("fix1-feed-repair")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	feeds.failNextUpdate()
	req := RepositoryCreateRequest{Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"}
	if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); err == nil {
		t.Fatal("first CreateRepository succeeded, want injected feed failure")
	}
	fresh := fix1RepoService(svc, h)
	if _, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); err != nil {
		t.Fatalf("resume CreateRepository: %v", err)
	}
	if quotes.calls != 1 || h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("replayed purchase: quotes=%d approve=%d create=%d", quotes.calls, h.txs.approveCalls, h.txs.createCalls)
	}
	if objs.putCalls() != 1 || feeds.updateCalls() != 2 {
		t.Fatalf("index writes = puts %d feed updates %d, want 1/2 (one failed attempt, one repair)", objs.putCalls(), feeds.updateCalls())
	}
	heads := svc.RepoIndex.Heads.(*memRepoIndexHeads)
	if intended, confirmed := heads.writeCounts(); intended != 1 || confirmed != 1 {
		t.Fatalf("head writes intended=%d confirmed=%d, want 1/1", intended, confirmed)
	}
	doc := readRepoIndex(t, objs, feeds, Registry{
		ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
	})
	if doc.Repos[req.Name].Stamp != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("index stamp = %q", doc.Repos[req.Name].Stamp)
	}
}

func TestCreateRepositoryNameMatchesFrozenPattern(t *testing.T) {
	svc, h, objs, _, _, _ := storageRepoHarness(t)
	ctx := context.Background()
	valid := []string{"a", "a.b_c-9", strings.Repeat("x", 100)}
	if !storageRepositoryNamePattern.MatchString("A.b_c-9") {
		t.Fatal("frozen OpenAPI pattern must accept uppercase names")
	}
	for _, name := range valid {
		if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{Name: name, Mode: "management"}); err != nil {
			t.Fatalf("valid name %q: %v", name, err)
		}
	}
	puts := objs.putCalls()
	invalid := []string{"", "a b", "a/b", "../escape", "a$b", "é", strings.Repeat("x", 101)}
	for _, name := range invalid {
		if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{Name: name, Mode: "management"}); !errors.Is(err, ErrStorageInvalid) {
			t.Fatalf("invalid name %q error = %v, want invalid", name, err)
		}
	}
	if objs.putCalls() != puts {
		t.Fatalf("invalid names wrote the index: %d -> %d", puts, objs.putCalls())
	}
}

func TestAddStorageDaysBoundary(t *testing.T) {
	base := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	got, err := addStorageDays(base, 30)
	if err != nil || !got.Equal(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("add 30 days = %s, %v", got, err)
	}
	for _, days := range []int{0, -1, maxTopUpDays + 1} {
		if _, err := addStorageDays(base, days); !errors.Is(err, ErrStorageInvalid) {
			t.Fatalf("days %d error = %v, want invalid", days, err)
		}
	}
	if _, err := addStorageDays(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), 1); !errors.Is(err, ErrStorageInvalid) {
		t.Fatalf("year overflow error = %v, want invalid", err)
	}
}

func TestStorageOperationClaimsResumeActiveAndReleaseTerminal(t *testing.T) {
	_, h, batch, quotes, _ := storageTopUpHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	intent := StorageTopUp{RegistryID: h.reg.ID, BatchID: batch, Days: 30, Pricing: quotes.pricing}
	first, err := h.store.CreateOrResumeStorageTopUp(ctx, intent, now)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	second, err := h.store.CreateOrResumeStorageTopUp(ctx, intent, now)
	if err != nil || second.ID != first.ID {
		t.Fatalf("resume active = %+v, %v; want id %d", second, err, first.ID)
	}
	if _, err := h.store.DB.Exec(`update storage_topups set stage='failed', failure_reason='chain transaction failed' where id=?`, first.ID); err != nil {
		t.Fatal(err)
	}
	third, err := h.store.CreateOrResumeStorageTopUp(ctx, intent, now)
	if err != nil {
		t.Fatalf("claim after terminal: %v", err)
	}
	if third.ID == first.ID {
		t.Fatal("terminal top-up still blocked a new logical claim")
	}
}

func TestCommitRepositoryCreateBatchIsAtomic(t *testing.T) {
	svc, h, _, _, _, _ := storageRepoHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	intent, err := svc.newDedicatedRepositoryCreate(ctx, h.reg, RepositoryCreateRequest{
		Name: "atomic-repo", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	}, now)
	if err != nil {
		t.Fatalf("build intent: %v", err)
	}
	row, err := h.store.CreateOrResumeRepositoryCreate(ctx, intent, now)
	if err != nil {
		t.Fatalf("claim repository: %v", err)
	}
	row, approveOp, err := h.store.ReserveRepositoryApproveOperation(ctx, row.ID)
	if err != nil {
		t.Fatalf("reserve approve: %v", err)
	}
	approved, err := h.exec.ExecuteApproveExact(ctx, approveOp.ID, h.reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender: testPostageContract, Amount: new(big.Int).Set(row.TotalBZZ),
		GasLimit: row.ApproveGas, GasFeeCap: new(big.Int).Set(row.GasFeeCap), GasTipCap: new(big.Int).Set(row.GasTipCap),
	}, nil)
	if err != nil {
		t.Fatalf("execute approve: %v", err)
	}
	if err := h.store.MarkRepositoryApproved(ctx, row.ID, approved.ID, now); err != nil {
		t.Fatalf("mark approved: %v", err)
	}
	row, createOp, err := h.store.ReserveRepositoryCreateOperation(ctx, row.ID)
	if err != nil {
		t.Fatalf("reserve create: %v", err)
	}
	conflict := testBatchID("fix1-atomic-conflict")
	insertStampBatch(t, h.store.DB, conflict, h.reg.ID, 19, nil)
	created := &chainpkg.BatchCreated{BatchID: conflict, Owner: common.HexToAddress(h.reg.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true}
	if err := h.store.CommitRepositoryCreateBatch(ctx, row.ID, createOp.ID, created, now); err == nil {
		t.Fatal("conflicting batch commit succeeded")
	}
	var stage string
	var bound []byte
	if err := h.store.DB.QueryRow(`select stage, batch_id from repository_creates where id=?`, row.ID).Scan(&stage, &bound); err != nil {
		t.Fatal(err)
	}
	if stage != repositoryCreateStageCreateReserved || bound != nil {
		t.Fatalf("failed commit advanced intent: stage=%q batch=%x", stage, bound)
	}
}
