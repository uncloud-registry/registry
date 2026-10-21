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

func TestStartTopUpResumesDurableIntentAfterCrash(t *testing.T) {
	errCrash := errors.New("injected crash")
	now := func() time.Time { return time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC) }
	cases := []struct {
		name string
		hook func(*Service) *func() error
	}{
		{"after intent", func(s *Service) *func() error { return &s.StorageAfterTopUpPersist }},
		{"after approve receipt", func(s *Service) *func() error { return &s.StorageAfterTopUpApprove }},
		{"after topup receipt", func(s *Service) *func() error { return &s.StorageAfterTopUpConfirm }},
		{"after expiry intent", func(s *Service) *func() error { return &s.StorageAfterTopUpExpiry }},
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

			fresh := fix1TopUpService(h, quotes, funding, now)
			op, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
			if err != nil {
				t.Fatalf("resume StartTopUp: %v", err)
			}
			if op.State != "succeeded" {
				t.Fatalf("resumed operation = %+v", op)
			}
			if quotes.calls != 1 || h.txs.approveCalls != 1 || h.txs.topUpCalls != 1 {
				t.Fatalf("replayed work: quotes=%d approve=%d topup=%d", quotes.calls, h.txs.approveCalls, h.txs.topUpCalls)
			}
			var ops int
			if err := h.store.DB.QueryRow(`select count(*) from chain_operations where registry_id=?`, h.reg.ID).Scan(&ops); err != nil {
				t.Fatalf("count operations: %v", err)
			}
			if ops != 2 {
				t.Fatalf("chain operations = %d, want approve+topup only", ops)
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
		name string
		hook func(*Service) *func() error
	}{
		{"after reserve", func(s *Service) *func() error { return &s.StorageAfterRepoReserve }},
		{"after approve receipt", func(s *Service) *func() error { return &s.StorageAfterRepoApprove }},
		{"after create receipt", func(s *Service) *func() error { return &s.StorageAfterRepoCreate }},
		{"after batch persistence", func(s *Service) *func() error { return &s.StorageAfterRepoBatch }},
		{"after index publication", func(s *Service) *func() error { return &s.StorageAfterRepoIndex }},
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

			fresh := fix1RepoService(svc, h)
			repo, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req)
			if err != nil {
				t.Fatalf("resume CreateRepository: %v", err)
			}
			if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
				t.Fatalf("resumed repository = %+v", repo)
			}
			if quotes.calls != 1 || h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
				t.Fatalf("replayed purchase: quotes=%d approve=%d create=%d", quotes.calls, h.txs.approveCalls, h.txs.createCalls)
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
			if ops != 2 || batches != 2 {
				t.Fatalf("writes ops=%d stamp_batches=%d, want 2/2", ops, batches)
			}
			var stage, batchID []byte
			if err := h.store.DB.QueryRow(`select stage, batch_id from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&stage, &batchID); err != nil {
				t.Fatalf("read repository intent: %v", err)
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
	pushDone := make(chan error, 1)
	go func() {
		pushDone <- svc.RepoIndex.EnsureRepo(ctx, pushReg, "team-private", spec.RepoIndexStampManagement)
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
		t.Fatalf("creator finished while the push held the index lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-pushDone; err != nil {
		t.Fatalf("first push: %v", err)
	}
	if err := <-createDone; !errors.Is(err, ErrStorageConflict) {
		t.Fatalf("creator error = %v, want conflict", err)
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
	pushDone := make(chan error, 1)
	go func() {
		pushDone <- svc.RepoIndex.EnsureRepo(ctx, pushReg, "team-private", spec.RepoIndexStampManagement)
	}()
	select {
	case err := <-pushDone:
		t.Fatalf("push completed while creator held the index lock: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-createDone; err != nil {
		t.Fatalf("creator: %v", err)
	}
	if err := <-pushDone; !errors.Is(err, ErrRepoNameReserved) {
		t.Fatalf("concurrent push error = %v, want ErrRepoNameReserved", err)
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
