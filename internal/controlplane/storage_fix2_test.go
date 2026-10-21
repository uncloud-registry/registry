package controlplane

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
)

func fix2TopUpService(h *chainExecutorHarness, quotes *storageQuoteSource, funding *storageFunding, now *time.Time) *Service {
	return &Service{
		Store: h.store, ChainExecutor: h.exec, TopUpQuotes: quotes, Funding: funding,
		BlockTime: 12 * time.Second, StorageNow: func() time.Time { return *now },
	}
}

func fix2Counts(t *testing.T, h *chainExecutorHarness) (ops, approve, topup, create int) {
	t.Helper()
	list, err := h.store.ListChainOperationsForRegistry(context.Background(), h.reg.ID)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	return len(list), h.txs.approveCalls, h.txs.topUpCalls, h.txs.createCalls
}

func TestTopUpResumesExactPreBoundOperationAcrossInterveningChainWork(t *testing.T) {
	cases := []struct {
		name        string
		hook        func(*Service) *func() error
		intervening func(*chainExecutorHarness) error
		wantApprove int
		wantTopUp   int
	}{
		{
			name:        "after approve receipt",
			hook:        func(s *Service) *func() error { return &s.StorageAfterTopUpApprove },
			wantApprove: 1, wantTopUp: 2,
			intervening: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteTopUp(context.Background(), h.reg.ID, TopUpRequest{BatchID: [32]byte{9}, AmountPerChunk: bigFromInt(1)})
				return err
			},
		},
		{
			name:        "after topup receipt",
			hook:        func(s *Service) *func() error { return &s.StorageAfterTopUpConfirm },
			wantApprove: 2, wantTopUp: 1,
			intervening: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
				return err
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, batch, quotes, funding := storageTopUpHarness(t)
			now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
			crash := errors.New("injected crash")
			hook := tc.hook(svc)
			*hook = func() error { return crash }
			ctx := context.Background()
			batchHex := hex.EncodeToString(batch[:])
			if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, crash) {
				t.Fatalf("first StartTopUp error = %v, want crash", err)
			}
			*hook = nil
			before, _, _, _ := fix2Counts(t, h)
			if err := tc.intervening(h); err != nil {
				t.Fatalf("intervening chain work: %v", err)
			}
			afterIntervening, _, _, _ := fix2Counts(t, h)
			if afterIntervening != before+1 {
				t.Fatalf("intervening operations = %d, want %d", afterIntervening, before+1)
			}

			fresh := fix2TopUpService(h, quotes, funding, &now)
			op, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
			if err != nil {
				t.Fatalf("resume StartTopUp: %v", err)
			}
			if op.State != "succeeded" {
				t.Fatalf("operation = %+v", op)
			}
			ops, approve, topup, _ := fix2Counts(t, h)
			if ops != 3 || approve != tc.wantApprove || topup != tc.wantTopUp {
				t.Fatalf("chain work ops=%d approve=%d topup=%d, want %d/%d", ops, approve, topup, tc.wantApprove, tc.wantTopUp)
			}
			var approveID, topupID int64
			if err := h.store.DB.QueryRow(`select approve_operation_id, topup_operation_id from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&approveID, &topupID); err != nil {
				t.Fatalf("read bound operation ids: %v", err)
			}
			if approveID <= 0 || topupID <= approveID {
				t.Fatalf("bound operation ids approve=%d topup=%d", approveID, topupID)
			}
			if op.ID != topupID {
				t.Fatalf("returned operation id = %d, want bound topup %d", op.ID, topupID)
			}
		})
	}
}

func TestStartTopUpCompletedRequestIsIdempotentAcrossRestart(t *testing.T) {
	svc, h, batch, quotes, funding := storageTopUpHarness(t)
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	first, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("first StartTopUp: %v", err)
	}
	opsBefore, approveBefore, topupBefore, _ := fix2Counts(t, h)
	var expiryBefore string
	if err := h.store.DB.QueryRow(`select expires_at from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&expiryBefore); err != nil {
		t.Fatalf("read first expiry: %v", err)
	}
	fresh := fix2TopUpService(h, quotes, funding, &now)
	second, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("retry StartTopUp: %v", err)
	}
	if second.ID != first.ID {
		t.Fatalf("retry operation id = %d, want completed %d", second.ID, first.ID)
	}
	opsAfter, approveAfter, topupAfter, _ := fix2Counts(t, h)
	if opsAfter != opsBefore || approveAfter != approveBefore || topupAfter != topupBefore {
		t.Fatalf("retry charged again: ops=%d->%d approve=%d->%d topup=%d->%d", opsBefore, opsAfter, approveBefore, approveAfter, topupBefore, topupAfter)
	}
	var expiryAfter string
	if err := h.store.DB.QueryRow(`select expires_at from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&expiryAfter); err != nil {
		t.Fatalf("read retry expiry: %v", err)
	}
	if expiryAfter != expiryBefore {
		t.Fatalf("retry extended expiry: %q -> %q", expiryBefore, expiryAfter)
	}
}

func TestStartTopUpFailedApproveAllowsNewLogicalRetry(t *testing.T) {
	svc, h, batch, quotes, funding := storageTopUpHarness(t)
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	calls := 0
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus {
		calls++
		if calls == 1 {
			return chainpkg.ReceiptReverted
		}
		return chainpkg.ReceiptSuccess
	}
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, ErrChainTransactionReverted) {
		t.Fatalf("first StartTopUp error = %v, want reverted", err)
	}
	fresh := fix2TopUpService(h, quotes, funding, &now)
	op, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("retry StartTopUp: %v", err)
	}
	if op.State != "succeeded" {
		t.Fatalf("retry operation = %+v", op)
	}
	if h.txs.approveCalls != 2 || h.txs.topUpCalls != 1 {
		t.Fatalf("retry calls approve=%d topup=%d, want 2/1", h.txs.approveCalls, h.txs.topUpCalls)
	}
	var completed, failed int
	if err := h.store.DB.QueryRow(`select count(*) from storage_topups where registry_id=? and stage='completed'`, h.reg.ID).Scan(&completed); err != nil {
		t.Fatalf("count completed: %v", err)
	}
	if err := h.store.DB.QueryRow(`select count(*) from storage_topups where registry_id=? and stage='failed'`, h.reg.ID).Scan(&failed); err != nil {
		t.Fatalf("count failed: %v", err)
	}
	if completed != 1 || failed != 1 {
		t.Fatalf("intents completed=%d failed=%d, want 1/1", completed, failed)
	}
}

func TestTopUpReservationCrashResumesSameBoundOperation(t *testing.T) {
	cases := []struct {
		name string
		hook func(*Service) *func() error
	}{
		{"after approve reservation", func(s *Service) *func() error { return &s.StorageAfterTopUpApproveReserve }},
		{"after topup reservation", func(s *Service) *func() error { return &s.StorageAfterTopUpTopUpReserve }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, batch, quotes, funding := storageTopUpHarness(t)
			now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
			crash := errors.New("injected crash")
			hook := tc.hook(svc)
			*hook = func() error { return crash }
			ctx := context.Background()
			batchHex := hex.EncodeToString(batch[:])
			if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, crash) {
				t.Fatalf("first StartTopUp error = %v, want crash", err)
			}
			*hook = nil
			var boundID int64
			if strings.Contains(tc.name, "approve") {
				if err := h.store.DB.QueryRow(`select approve_operation_id from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&boundID); err != nil {
					t.Fatalf("read approve binding: %v", err)
				}
			} else {
				if err := h.store.DB.QueryRow(`select topup_operation_id from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&boundID); err != nil {
					t.Fatalf("read topup binding: %v", err)
				}
			}
			fresh := fix2TopUpService(h, quotes, funding, &now)
			op, err := fresh.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
			if err != nil {
				t.Fatalf("resume StartTopUp: %v", err)
			}
			if op.State != "succeeded" || h.txs.approveCalls != 1 || h.txs.topUpCalls != 1 {
				t.Fatalf("resume operation=%+v calls approve=%d topup=%d", op, h.txs.approveCalls, h.txs.topUpCalls)
			}
			ops, _, _, _ := fix2Counts(t, h)
			if ops != 2 {
				t.Fatalf("chain operations = %d, want the same bound pair", ops)
			}
			var finalID int64
			if strings.Contains(tc.name, "approve") {
				if err := h.store.DB.QueryRow(`select approve_operation_id from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&finalID); err != nil {
					t.Fatalf("read approve binding: %v", err)
				}
			} else {
				if err := h.store.DB.QueryRow(`select topup_operation_id from storage_topups where registry_id=? and days=30`, h.reg.ID).Scan(&finalID); err != nil {
					t.Fatalf("read topup binding: %v", err)
				}
			}
			if finalID != boundID {
				t.Fatalf("resumed binding id = %d, want %d", finalID, boundID)
			}
		})
	}
}

func TestCreateDedicatedRepositoryResumesExactPreBoundOperationAcrossInterveningChainWork(t *testing.T) {
	cases := []struct {
		name        string
		hook        func(*Service) *func() error
		wantApprove int
		wantTopUp   int
		wantCreate  int
		reserveOnly bool
	}{
		{"after approve reservation", func(s *Service) *func() error { return &s.StorageAfterRepoApproveReserve }, 1, 0, 1, true},
		{"after create reservation", func(s *Service) *func() error { return &s.StorageAfterRepoCreateReserve }, 1, 0, 1, true},
		{"after approve receipt", func(s *Service) *func() error { return &s.StorageAfterRepoApprove }, 1, 1, 1, false},
		{"after create receipt", func(s *Service) *func() error { return &s.StorageAfterRepoCreate }, 1, 1, 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, h, _, _, _, quotes := storageRepoHarness(t)
			dedicated := testBatchID("fix2-exact-repository")
			h.decoder.created = chainpkg.BatchCreated{
				BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
				Depth: 20, BucketDepth: 16, Immutable: true,
			}
			h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			crash := errors.New("injected crash")
			hook := tc.hook(svc)
			*hook = func() error { return crash }
			ctx := context.Background()
			req := RepositoryCreateRequest{Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none"}
			if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); err == nil {
				t.Fatal("first CreateRepository succeeded, want injected crash")
			}
			*hook = nil
			wantOps := 3
			if tc.reserveOnly {
				wantOps = 2
			} else {
				before, _, _, _ := fix2Counts(t, h)
				if _, err := h.exec.ExecuteTopUp(ctx, h.reg.ID, TopUpRequest{BatchID: [32]byte{9}, AmountPerChunk: bigFromInt(1)}); err != nil {
					t.Fatalf("intervening topup: %v", err)
				}
				afterIntervening, _, _, _ := fix2Counts(t, h)
				if afterIntervening != before+1 {
					t.Fatalf("intervening operations = %d, want %d", afterIntervening, before+1)
				}
			}

			fresh := fix1RepoService(svc, h)
			repo, err := fresh.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req)
			if err != nil {
				t.Fatalf("resume CreateRepository: %v", err)
			}
			if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
				t.Fatalf("repository = %+v", repo)
			}
			ops, approve, topup, create := fix2Counts(t, h)
			if ops != wantOps || approve != tc.wantApprove || topup != tc.wantTopUp || create != tc.wantCreate {
				t.Fatalf("chain work ops=%d approve=%d topup=%d create=%d, want %d/%d/%d/%d", ops, approve, topup, create, wantOps, tc.wantApprove, tc.wantTopUp, tc.wantCreate)
			}
			if quotes.calls != 1 {
				t.Fatalf("quotes = %d, want 1", quotes.calls)
			}
			var approveID, createID int64
			if err := h.store.DB.QueryRow(`select approve_operation_id, create_operation_id from repository_creates where registry_id=? and name=?`, h.reg.ID, req.Name).Scan(&approveID, &createID); err != nil {
				t.Fatalf("read bound ids: %v", err)
			}
			if approveID <= 0 || createID <= approveID {
				t.Fatalf("bound ids approve=%d create=%d", approveID, createID)
			}
		})
	}
}

func TestRepositoryReservationBlocksIndependentPushWriter(t *testing.T) {
	svc, h, objs, feeds, management, _ := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("fix2-independent-writer")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	independent := &RepoIndexWriter{
		Documents: svc.RepoIndex.Documents, Feeds: svc.RepoIndex.Feeds, Resolve: svc.RepoIndex.Resolve,
		Heads: svc.RepoIndex.Heads, MaxRepos: svc.RepoIndex.MaxRepos, Now: svc.RepoIndex.Now,
		Reservations: h.store, NameClaims: h.store,
	}
	var pushErr error
	svc.StorageAfterRepoReserve = func() error {
		pushErr = independent.EnsureRepo(ctx, pushReg, "team-private", spec.RepoIndexStampManagement)
		return nil
	}
	repo, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
		Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	})
	if err != nil {
		t.Fatalf("CreateRepository: %v", err)
	}
	if !errors.Is(pushErr, ErrRepoNameReserved) {
		t.Fatalf("independent push error = %v, want ErrRepoNameReserved", pushErr)
	}
	if repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("repository = %+v", repo)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 || objs.putCalls() != 1 || feeds.updateCalls() != 1 {
		t.Fatalf("writes approve=%d create=%d puts=%d feeds=%d, want one purchase and one index publication", h.txs.approveCalls, h.txs.createCalls, objs.putCalls(), feeds.updateCalls())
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
