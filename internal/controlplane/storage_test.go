package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

func TestStorageRemainingBalanceNormalisesAndSaturates(t *testing.T) {
	cases := []struct {
		name        string
		normalised  *big.Int
		lastPrice   *big.Int
		current     uint64
		lastUpdated uint64
		want        string
		wantErr     bool
	}{
		{name: "normal", normalised: big.NewInt(1000), lastPrice: big.NewInt(7), current: 110, lastUpdated: 100, want: "930"},
		{name: "saturates at zero", normalised: big.NewInt(100), lastPrice: big.NewInt(7), current: 200, lastUpdated: 100, want: "0"},
		{name: "equal blocks", normalised: big.NewInt(100), lastPrice: big.NewInt(7), current: 100, lastUpdated: 100, want: "100"},
		{name: "future last updated", normalised: big.NewInt(100), lastPrice: big.NewInt(7), current: 99, lastUpdated: 100, wantErr: true},
		{name: "nil normalised", normalised: nil, lastPrice: big.NewInt(7), current: 100, lastUpdated: 99, wantErr: true},
		{name: "nil price", normalised: big.NewInt(100), lastPrice: nil, current: 100, lastUpdated: 99, wantErr: true},
		{name: "negative normalised", normalised: big.NewInt(-1), lastPrice: big.NewInt(7), current: 100, lastUpdated: 99, wantErr: true},
		{name: "negative price", normalised: big.NewInt(100), lastPrice: big.NewInt(-7), current: 100, lastUpdated: 99, wantErr: true},
		{name: "zero price", normalised: big.NewInt(100), lastPrice: big.NewInt(0), current: 100, lastUpdated: 99, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := stamper.RemainingBalance(tc.normalised, tc.lastPrice, tc.current, tc.lastUpdated)
			if tc.wantErr {
				if !errors.Is(err, stamper.ErrBadBatchInfo) {
					t.Fatalf("error = %v, want ErrBadBatchInfo", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("RemainingBalance: %v", err)
			}
			if got.String() != tc.want {
				t.Fatalf("remaining = %s, want %s", got, tc.want)
			}
		})
	}
}

type storageChain struct {
	batches    map[[32]byte]chainpkg.BatchState
	economics  chainpkg.Economics
	batchErr   error
	econErr    error
	batchCalls int
}

func (c *storageChain) Batch(_ context.Context, id [32]byte) (chainpkg.BatchState, error) {
	c.batchCalls++
	if c.batchErr != nil {
		return chainpkg.BatchState{}, c.batchErr
	}
	state, ok := c.batches[id]
	if !ok {
		return chainpkg.BatchState{}, errors.New("unknown batch")
	}
	return state, nil
}

func (c *storageChain) Economics(context.Context) (chainpkg.Economics, error) {
	return c.economics, c.econErr
}

func storageTestService(t *testing.T) (*Service, *Store, Registry, User, *storageChain, *stamper.Service) {
	t.Helper()
	ctx := context.Background()
	store := newChainOperationTestStore(t)
	owner, err := store.CreateUser(ctx, "storage-owner@example.test", "hash")
	if err != nil {
		t.Fatalf("create owner: %v", err)
	}
	batch := testBatchID("storage-management")
	reg, err := store.CreateRegistry(ctx, Registry{
		Slug: "storagereg", Host: "storagereg.example.test", ENSName: "storagereg.eth",
		OwnerUserID: owner.ID, FeedOwnerAddress: "0x1111111111111111111111111111111111111111",
		DefaultStampBatchID: hex.EncodeToString(batch[:]),
	}, nil, nil)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	if _, err := store.CreateMembership(ctx, Membership{RegistryID: reg.ID, UserID: owner.ID, Role: RoleAdmin, CanPull: true, CanPush: true}); err != nil {
		t.Fatalf("create membership: %v", err)
	}
	chain := &storageChain{batches: map[[32]byte]chainpkg.BatchState{}, economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	stamps := stamper.NewService(store.DB, stamper.Options{})
	svc := &Service{
		Store: store, Stamps: stamps, Postage: chain, BlockTime: 12 * time.Second,
		StampExpiringThreshold: 7 * 24 * time.Hour,
		StorageNow:             func() time.Time { return time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC) },
	}
	return svc, store, reg, owner, chain, stamps
}

func TestListStampsCombinesChainBalanceUsageAndExpiry(t *testing.T) {
	svc, store, reg, owner, chain, _ := storageTestService(t)
	ctx := context.Background()
	batch := testBatchID("storage-management")
	expires := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	insertStampBatch(t, store.DB, batch, reg.ID, 20, &expires)
	if _, err := store.DB.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 1, ?, ?, 0, 0)`, batch[:], bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)); err != nil {
		t.Fatalf("seed item: %v", err)
	}
	chain.batches[batch] = chainpkg.BatchState{
		Owner: common.HexToAddress(reg.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true,
		NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(90),
	}

	list, err := svc.ListStamps(ctx, owner.ID, reg.ID)
	if err != nil {
		t.Fatalf("ListStamps: %v", err)
	}
	if list.RegistryID != reg.ID || len(list.Stamps) != 1 {
		t.Fatalf("list = %+v, want one stamp for registry %d", list, reg.ID)
	}
	stamp := list.Stamps[0]
	if stamp.BatchID != hex.EncodeToString(batch[:]) || stamp.Label != "management" || !stamp.Management {
		t.Fatalf("identity = %+v", stamp)
	}
	if stamp.Depth != 20 || stamp.BucketDepth != 16 || stamp.UtilizationBPS != 625 {
		t.Fatalf("depth/usage = %+v, want depth 20 and 625 bps", stamp)
	}
	if stamp.CapacityBytes != 1<<(20+11) {
		t.Fatalf("capacity = %d, want %d", stamp.CapacityBytes, int64(1)<<(20+11))
	}
	if stamp.RemainingBalance != "900" || stamp.LastPrice != "10" {
		t.Fatalf("amounts = %s/%s, want 900/10", stamp.RemainingBalance, stamp.LastPrice)
	}
	if stamp.ExpiresInSeconds != 1080 {
		t.Fatalf("expiresInSeconds = %d, want 1080", stamp.ExpiresInSeconds)
	}
	wantExpiry := time.Date(2026, 10, 18, 12, 18, 0, 0, time.UTC)
	if !stamp.EstimatedExpiryAt.Equal(wantExpiry) {
		t.Fatalf("estimated expiry = %s, want %s", stamp.EstimatedExpiryAt, wantExpiry)
	}
	if stamp.Status != "expiring" {
		t.Fatalf("status = %q, want expiring", stamp.Status)
	}
}

func TestStartTopUpAfterCompletionWindowIsANewLogicalTopUp(t *testing.T) {
	svc, h, batch, quotes, _ := storageTopUpHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	batchHex := hex.EncodeToString(batch[:])
	first, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("first StartTopUp: %v", err)
	}
	// The accepted quote defines the duplicate/retry window. Once it has
	// elapsed, the same user request is a new logical top-up.
	now = now.Add(3 * time.Minute)
	svc.StorageNow = func() time.Time { return now }
	quotes.pricing.ValidUntil = now.Add(2 * time.Minute)
	if _, err := h.store.DB.Exec(`update storage_topups set quote_expires_at=? where registry_id=? and stage='completed'`,
		now.Add(-time.Minute).Format(time.RFC3339Nano), h.reg.ID); err != nil {
		t.Fatalf("expire completed quote: %v", err)
	}
	second, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("second StartTopUp: %v", err)
	}
	if second.ID == first.ID {
		t.Fatalf("second logical top-up reused operation %d", first.ID)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 4 || h.txs.approveCalls != 2 || h.txs.topUpCalls != 2 {
		t.Fatalf("second top-up writes = ops=%d approve=%d topup=%d", len(ops), h.txs.approveCalls, h.txs.topUpCalls)
	}
	var expires string
	if err := h.store.DB.QueryRow(`select coalesce(expires_at,'') from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&expires); err != nil {
		t.Fatalf("read expiry: %v", err)
	}
	want := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
	if expires != want {
		t.Fatalf("two same-duration top-ups expiry = %q, want cumulative %q", expires, want)
	}
}

func TestConcurrentDifferentTopUpsExecuteSeparately(t *testing.T) {
	svc, h, batch, quotes, _ := storageTopUpHarness(t)
	quotes.amountPerDay = 1
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	start := make(chan struct{})
	errs := make(chan error, 2)
	for _, days := range []int{10, 20} {
		go func(days int) {
			<-start
			_, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: days})
			errs <- err
		}(days)
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent different StartTopUp: %v", err)
		}
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 4 || h.txs.topUpCalls != 2 || h.txs.approveCalls != 2 {
		t.Fatalf("operations=%d approve=%d topup=%d, want 4/2/2", len(ops), h.txs.approveCalls, h.txs.topUpCalls)
	}
	amounts := map[string]bool{}
	for _, req := range h.txs.topUpReqs {
		amounts[req.AmountPerChunk.String()] = true
	}
	if !amounts["10"] || !amounts["20"] || len(amounts) != 2 {
		t.Fatalf("top-up amounts = %v, want 10 and 20", amounts)
	}
}

func TestStartTopUpChainFailureLeavesExpiryAndHasNoTopUpWrite(t *testing.T) {
	svc, h, batch, _, _ := storageTopUpHarness(t)
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	var before string
	if err := h.store.DB.QueryRow(`select coalesce(expires_at,'') from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&before); err != nil {
		t.Fatalf("read initial expiry: %v", err)
	}
	h.network.receiptStatus = chainpkg.ReceiptReverted
	h.decoder.created = chainpkg.BatchCreated{}
	if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, ErrChainTransactionReverted) {
		t.Fatalf("chain failure error = %v, want reverted", err)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 1 || ops[0].Step != ChainOperationStepApprove || h.txs.topUpCalls != 0 {
		t.Fatalf("failure operations=%+v topupCalls=%d", ops, h.txs.topUpCalls)
	}
	var after string
	if err := h.store.DB.QueryRow(`select coalesce(expires_at,'') from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&after); err != nil {
		t.Fatalf("read expiry after failure: %v", err)
	}
	if after != before {
		t.Fatalf("expiry moved on failure: %q -> %q", before, after)
	}
}

func TestListStampsRejectsFutureBlockAndForeignMember(t *testing.T) {
	svc, store, reg, owner, chain, _ := storageTestService(t)
	ctx := context.Background()
	batch := testBatchID("storage-management")
	insertStampBatch(t, store.DB, batch, reg.ID, 20, nil)
	chain.batches[batch] = chainpkg.BatchState{
		Owner: common.HexToAddress(reg.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true,
		NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(101),
	}
	if _, err := svc.ListStamps(ctx, owner.ID, reg.ID); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatalf("future block error = %v, want ErrStorageUnavailable", err)
	}

	other, err := store.CreateUser(ctx, "storage-other@example.test", "hash")
	if err != nil {
		t.Fatalf("create other: %v", err)
	}
	if _, err := svc.ListStamps(ctx, other.ID, reg.ID); !errors.Is(err, ErrStorageNotFound) {
		t.Fatalf("non-member error = %v, want ErrStorageNotFound", err)
	}
}

type storageQuoteSource struct {
	mu           sync.Mutex
	pricing      TopUpPricing
	err          error
	calls        int
	lastDays     int
	amountPerDay int64
}

func (f *storageQuoteSource) QuoteTopUp(_ context.Context, owner common.Address, batchID [32]byte, depth uint8, days uint32) (TopUpPricing, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastDays = int(days)
	if f.err != nil {
		return TopUpPricing{}, f.err
	}
	if owner == (common.Address{}) || depth != 20 || batchID == ([32]byte{}) {
		return TopUpPricing{}, ErrStorageInvalid
	}
	pricing := f.pricing
	if f.amountPerDay != 0 {
		pricing.AmountPerChunk = big.NewInt(int64(days) * f.amountPerDay)
	}
	return pricing, nil
}

type storageFunding struct {
	balances chainpkg.Balances
	err      error
	calls    int
}

func (f *storageFunding) Balances(context.Context, common.Address) (chainpkg.Balances, error) {
	f.calls++
	return f.balances, f.err
}

func storageTopUpHarness(t *testing.T) (*Service, *chainExecutorHarness, [32]byte, *storageQuoteSource, *storageFunding) {
	t.Helper()
	h := newChainExecutorHarness(t)
	if _, err := h.store.CreateMembership(context.Background(), Membership{RegistryID: h.reg.ID, UserID: h.reg.OwnerUserID, Role: RoleAdmin, CanPull: true, CanPush: true}); err != nil {
		t.Fatalf("owner membership: %v", err)
	}
	batch := testBatchID("storage-topup")
	expires := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	insertStampBatch(t, h.store.DB, batch, h.reg.ID, 20, &expires)
	chain := &storageChain{
		batches: map[[32]byte]chainpkg.BatchState{
			batch: {
				Owner: common.HexToAddress(h.reg.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true,
				NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(100),
			},
		},
		economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100},
	}
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	quotes := &storageQuoteSource{pricing: TopUpPricing{
		AmountPerChunk: big.NewInt(100), TotalBZZ: new(big.Int).Lsh(big.NewInt(100), 20),
		NativeGasCost: big.NewInt(5), LastPrice: big.NewInt(10), ApproveGas: 21000, TopUpGas: 22000,
		GasFeeCap: big.NewInt(20), GasTipCap: big.NewInt(1), ValidUntil: now.Add(2 * time.Minute),
	}}
	funding := &storageFunding{balances: chainpkg.Balances{Native: big.NewInt(1_000_000), BZZ: new(big.Int).Lsh(big.NewInt(1000), 20)}}
	svc := &Service{
		Store: h.store, ChainExecutor: h.exec, Postage: chain, Stamps: stamper.NewService(h.store.DB, stamper.Options{}),
		Quotes: nil, TopUpQuotes: quotes, Funding: funding, BlockTime: 12 * time.Second,
		StampExpiringThreshold: 7 * 24 * time.Hour, StorageNow: func() time.Time { return now },
	}
	return svc, h, batch, quotes, funding
}

func TestTopUpQuoteStartStatusAndForwardOnlyExpiry(t *testing.T) {
	svc, h, batch, quotes, funding := storageTopUpHarness(t)
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	quote, err := svc.GetTopUpQuote(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, 30)
	if err != nil {
		t.Fatalf("GetTopUpQuote: %v", err)
	}
	if quote.BatchID != batchHex || quote.Days != 30 || quote.TopUpAmount != "100" ||
		quote.NativeGasCost != "5" || quote.LastPrice != "10" || quote.ValidForSeconds != 120 {
		t.Fatalf("quote = %+v", quote)
	}
	op, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
	if err != nil {
		t.Fatalf("StartTopUp: %v", err)
	}
	if op.State != "succeeded" || op.RegistryID != h.reg.ID || op.Kind != ChainOperationKindTopUp {
		t.Fatalf("operation = %+v", op)
	}
	_, polled, err := svc.registryLifecycle(ctx, h.reg)
	if err != nil {
		t.Fatalf("registryLifecycle: %v", err)
	}
	if polled == nil || polled.ID != op.ID || polled.State != "succeeded" {
		t.Fatalf("terminal top-up poll = %+v, want operation %d succeeded", polled, op.ID)
	}
	ops, err := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	if len(ops) != 2 || ops[0].Step != ChainOperationStepApprove || ops[1].Step != ChainOperationStepTopUp {
		t.Fatalf("operations = %+v, want exactly approve then topup", ops)
	}
	if h.txs.approveCalls != 1 || h.txs.topUpCalls != 1 || quotes.calls != 2 || funding.calls != 1 {
		t.Fatalf("calls approve=%d topup=%d quote=%d funding=%d", h.txs.approveCalls, h.txs.topUpCalls, quotes.calls, funding.calls)
	}
	if got := h.txs.approveReqs[0].Amount; got.Cmp(new(big.Int).Lsh(big.NewInt(100), 20)) != 0 {
		t.Fatalf("approve amount = %s", got)
	}
	if got := h.txs.topUpReqs[0].AmountPerChunk; got.Cmp(big.NewInt(100)) != 0 {
		t.Fatalf("topup amount = %s", got)
	}
	var expires string
	if err := h.store.DB.QueryRow(`select coalesce(expires_at,'') from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]).Scan(&expires); err != nil {
		t.Fatalf("read expiry: %v", err)
	}
	wantExpiry := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
	if expires != wantExpiry {
		t.Fatalf("expiry = %q, want %q", expires, wantExpiry)
	}
	status, err := svc.GetTopUpStatus(ctx, h.reg.OwnerUserID, h.reg.ID, op.ID)
	if err != nil {
		t.Fatalf("GetTopUpStatus: %v", err)
	}
	if status.State != "succeeded" || status.TransactionHash == nil || *status.TransactionHash == "" {
		t.Fatalf("status = %+v", status)
	}
}

func TestStartTopUpRejectsAuthorizationBatchExpiryAndForeignIDs(t *testing.T) {
	svc, h, batch, quotes, _ := storageTopUpHarness(t)
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	viewer, err := h.store.CreateUser(ctx, "storage-viewer@example.test", "hash")
	if err != nil {
		t.Fatalf("create viewer: %v", err)
	}
	if _, err := h.store.CreateMembership(ctx, Membership{RegistryID: h.reg.ID, UserID: viewer.ID, Role: RoleReader, CanPull: true}); err != nil {
		t.Fatalf("viewer membership: %v", err)
	}
	if _, err := svc.GetTopUpQuote(ctx, viewer.ID, h.reg.ID, batchHex, 30); !errors.Is(err, ErrStorageForbidden) {
		t.Fatalf("viewer quote error = %v, want forbidden", err)
	}
	if _, err := svc.StartTopUp(ctx, viewer.ID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, ErrStorageForbidden) {
		t.Fatalf("viewer start error = %v, want forbidden", err)
	}
	if _, err := svc.GetTopUpQuote(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, 0); !errors.Is(err, ErrStorageInvalid) {
		t.Fatalf("zero days error = %v, want invalid", err)
	}
	foreign := testBatchID("foreign")
	if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, hex.EncodeToString(foreign[:]), TopUpStartRequest{Days: 30}); !errors.Is(err, ErrStorageNotFound) {
		t.Fatalf("foreign batch error = %v, want not found", err)
	}
	if _, err := h.store.DB.Exec(`delete from stamp_batches where registry_id=? and batch_id=?`, h.reg.ID, batch[:]); err != nil {
		t.Fatalf("replace batch row: %v", err)
	}
	past := time.Date(2026, 10, 18, 11, 59, 59, 0, time.UTC)
	insertStampBatch(t, h.store.DB, batch, h.reg.ID, 20, &past)
	if _, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30}); !errors.Is(err, ErrStorageBatchExpired) {
		t.Fatalf("expired error = %v, want expired", err)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 0 || h.txs.approveCalls != 0 || h.txs.topUpCalls != 0 || quotes.calls != 0 {
		t.Fatalf("rejections wrote chain state: ops=%d approve=%d topup=%d quotes=%d", len(ops), h.txs.approveCalls, h.txs.topUpCalls, quotes.calls)
	}
}

func TestConcurrentTopUpsJoinTheSameDurableOperation(t *testing.T) {
	svc, h, batch, _, _ := storageTopUpHarness(t)
	ctx := context.Background()
	batchHex := hex.EncodeToString(batch[:])
	start := make(chan struct{})
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			_, err := svc.StartTopUp(ctx, h.reg.OwnerUserID, h.reg.ID, batchHex, TopUpStartRequest{Days: 30})
			errs <- err
		}()
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent StartTopUp: %v", err)
		}
	}
	ops, err := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	if len(ops) != 2 {
		t.Fatalf("chain operations = %d, want exactly 2", len(ops))
	}
	if h.txs.approveCalls != 1 || h.txs.topUpCalls != 1 {
		t.Fatalf("transactions approve=%d topup=%d, want one each", h.txs.approveCalls, h.txs.topUpCalls)
	}
}

type storageLifecycleQuotes struct {
	quote   LifecycleQuote
	err     error
	calls   int
	last    RegistryQuoteInputs
	entered chan struct{}
	release chan struct{}
}

func (f *storageLifecycleQuotes) Quote(ctx context.Context, owner common.Address, inputs RegistryQuoteInputs) (LifecycleQuote, error) {
	f.calls++
	f.last = inputs
	if f.entered != nil {
		close(f.entered)
		select {
		case <-f.release:
		case <-ctx.Done():
			return LifecycleQuote{}, ctx.Err()
		}
	}
	if f.err != nil {
		return LifecycleQuote{}, f.err
	}
	if owner == (common.Address{}) {
		return LifecycleQuote{}, ErrStorageInvalid
	}
	return f.quote, nil
}

func TestCreateDedicatedRepositoryRenewsNameClaimDuringSlowPurchase(t *testing.T) {
	svc, h, _, _, management, quotes := storageRepoHarness(t)
	var clockMu sync.Mutex
	current := time.Now().UTC()
	now := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return current
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		current = current.Add(d)
		clockMu.Unlock()
	}
	svc.StorageNow = now
	svc.RepoIndex.Now = now
	svc.repoNameClaimLease = 60 * time.Millisecond
	// Keep the real-time heartbeat comfortably outside the duration of the
	// competing DB probe. The injected clock advances the lease boundary; a
	// rapid ticker would only create unrelated SQLite writer contention under
	// race instrumentation.
	svc.repoNameClaimRenewInterval = 2 * time.Second
	renewed := make(chan struct{}, 1)
	svc.StorageAfterRepoClaimRenew = func() {
		select {
		case renewed <- struct{}{}:
		default:
		}
	}
	quotes.quote.Quote.ValidUntil = now().Add(time.Minute)
	quotes.entered = make(chan struct{})
	quotes.release = make(chan struct{})
	dedicated := testBatchID("slow-claim-renewal")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	ctx := context.Background()
	done := make(chan error, 1)
	go func() {
		_, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
			Name: "slow-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
		})
		done <- err
	}()
	<-quotes.entered
	advance(40 * time.Millisecond)
	select {
	case <-renewed:
	case <-time.After(5 * time.Second):
		t.Fatal("repository-name claim was not renewed")
	}
	advance(30 * time.Millisecond)
	pushReg := h.reg
	pushReg.DefaultStampBatchID = hex.EncodeToString(management[:])
	if err := independentRepoIndexWriter(svc, h).EnsureRepo(ctx, pushReg, "slow-private", spec.RepoIndexStampManagement); !errors.Is(err, ErrRepoNameReserved) {
		t.Fatalf("push during slow purchase error = %v, want ErrRepoNameReserved", err)
	}
	close(quotes.release)
	if err := <-done; err != nil {
		t.Fatalf("slow CreateRepository: %v", err)
	}
}

func storageRepoHarness(t *testing.T) (*Service, *chainExecutorHarness, *repoIndexObjectStore, *repoIndexFeedStore, [32]byte, *storageLifecycleQuotes) {
	t.Helper()
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	if _, err := h.store.CreateMembership(ctx, Membership{RegistryID: h.reg.ID, UserID: h.reg.OwnerUserID, Role: RoleAdmin, CanPull: true, CanPush: true}); err != nil {
		t.Fatalf("owner membership: %v", err)
	}
	management := testBatchID("storage-repo-management")
	insertStampBatch(t, h.store.DB, management, h.reg.ID, 20, nil)
	if _, err := h.store.DB.Exec(`update registries set default_stamp_batch_id=? where id=?`, hex.EncodeToString(management[:]), h.reg.ID); err != nil {
		t.Fatalf("set management batch: %v", err)
	}
	w, objs, feeds, _ := newRepoIndexWriter(t, 0)
	w.Reservations = h.store
	w.NameClaims = h.store
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	w.Now = func() time.Time { return now }
	quotes := &storageLifecycleQuotes{quote: LifecycleQuote{
		Quote: quote.Quote{
			Depth: 20, UsableBytes: 1 << 31, InitialBalancePerChunk: big.NewInt(100),
			TotalBZZ: new(big.Int).Lsh(big.NewInt(100), 20), ApproveGas: 21000,
			CreateGas: 50000, NativeGasCost: big.NewInt(5), ValidUntil: now.Add(2 * time.Minute),
		},
		GasFeeCap: big.NewInt(20), GasTipCap: big.NewInt(1),
	}}
	funding := &storageFunding{balances: chainpkg.Balances{Native: big.NewInt(1_000_000), BZZ: new(big.Int).Lsh(big.NewInt(1000), 20)}}
	svc := &Service{
		Store: h.store, ChainExecutor: h.exec, RepoIndex: w, Quotes: quotes, Funding: funding,
		BlockTime: 12 * time.Second, StorageNow: func() time.Time { return now },
	}
	return svc, h, objs, feeds, management, quotes
}

func TestCreateManagementRepositoryUsesDefaultBatchAndIsIdempotent(t *testing.T) {
	svc, h, objs, feeds, management, _ := storageRepoHarness(t)
	ctx := context.Background()
	repo, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{Name: "backend-api", Mode: "management"})
	if err != nil {
		t.Fatalf("CreateRepository: %v", err)
	}
	if repo.Name != "backend-api" || repo.Mode != "management" || repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(management[:]) {
		t.Fatalf("repository = %+v", repo)
	}
	if count := repoIndexWriteCounts(t, svc); count != (repoIndexWrites{puts: 1, intended: 1, feed: 1, confirmed: 1}) {
		t.Fatalf("management index writes = %+v, want one full publication", count)
	}
	doc := readRepoIndex(t, objs, feeds, Registry{
		ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
	})
	if got := doc.Repos["backend-api"].Stamp; got != spec.RepoIndexStampManagement {
		t.Fatalf("management index stamp = %q, want sentinel %q", got, spec.RepoIndexStampManagement)
	}
	ops, _ := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 0 {
		t.Fatalf("management creation wrote chain operations: %d", len(ops))
	}
	if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{Name: "backend-api", Mode: "management"}); err != nil {
		t.Fatalf("idempotent CreateRepository: %v", err)
	}
	if count := repoIndexWriteCounts(t, svc); count != (repoIndexWrites{puts: 1, intended: 1, feed: 1, confirmed: 1}) {
		t.Fatalf("duplicate management creation wrote again: %+v", count)
	}
}

func TestCreateRepositoryAuthorizationAndValidation(t *testing.T) {
	svc, h, _, _, _, _ := storageRepoHarness(t)
	ctx := context.Background()
	for _, role := range []string{RoleWriter, RoleReader} {
		user, err := h.store.CreateUser(ctx, role+"@example.test", "hash")
		if err != nil {
			t.Fatalf("create %s: %v", role, err)
		}
		if _, err := h.store.CreateMembership(ctx, Membership{RegistryID: h.reg.ID, UserID: user.ID, Role: role, CanPull: true, CanPush: role == RoleWriter}); err != nil {
			t.Fatalf("membership %s: %v", role, err)
		}
		if _, err := svc.CreateRepository(ctx, user.ID, h.reg.ID, RepositoryCreateRequest{Name: "denied", Mode: "management"}); !errors.Is(err, ErrStorageForbidden) {
			t.Fatalf("%s create error = %v, want forbidden", role, err)
		}
	}
	for _, req := range []RepositoryCreateRequest{
		{Name: "../escape", Mode: "management"},
		{Name: "backend/api", Mode: "management"},
		{Name: "valid", Mode: "nonsense"},
		{Name: "valid", Mode: "management", SizeBytes: 1},
		{Name: "valid", Mode: "dedicated"},
	} {
		if _, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, req); !errors.Is(err, ErrStorageInvalid) {
			t.Fatalf("request %+v error = %v, want invalid", req, err)
		}
	}
}

func TestCreateDedicatedRepositoryBuysOwnedBatchThenWritesIndex(t *testing.T) {
	svc, h, objs, feeds, management, quotes := storageRepoHarness(t)
	ctx := context.Background()
	dedicated := testBatchID("storage-repo-dedicated")
	h.decoder.created = chainpkg.BatchCreated{
		BatchID: dedicated, Owner: common.HexToAddress(h.reg.FeedOwnerAddress),
		Depth: 20, BucketDepth: 16, Immutable: true,
	}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	repo, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
		Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	})
	if err != nil {
		t.Fatalf("CreateRepository dedicated: %v", err)
	}
	if repo.Mode != "dedicated" || repo.BatchID == nil || *repo.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("repository = %+v", repo)
	}
	if quotes.calls != 1 || quotes.last.SizeBytes != 1<<20 || quotes.last.DurationDays != 30 || quotes.last.Redundancy != "none" {
		t.Fatalf("quote calls=%d inputs=%+v", quotes.calls, quotes.last)
	}
	ops, err := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	if len(ops) != 2 || ops[0].Step != ChainOperationStepApprove || ops[1].Step != ChainOperationStepCreate {
		t.Fatalf("operations = %+v, want approve then create", ops)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("transactions approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
	var stampBatches int
	if err := h.store.DB.QueryRow(`select count(*) from stamp_batches where registry_id=?`, h.reg.ID).Scan(&stampBatches); err != nil {
		t.Fatalf("count batches: %v", err)
	}
	if stampBatches != 2 {
		t.Fatalf("stamp_batches = %d, want management + dedicated", stampBatches)
	}
	var gotManagement string
	if err := h.store.DB.QueryRow(`select default_stamp_batch_id from registries where id=?`, h.reg.ID).Scan(&gotManagement); err != nil {
		t.Fatalf("read default batch: %v", err)
	}
	if gotManagement != hex.EncodeToString(management[:]) {
		t.Fatalf("default batch changed to %q", gotManagement)
	}
	if objs.putCalls() != 1 || feeds.updateCalls() != 1 {
		t.Fatalf("index writes = %d/%d, want 1/1", objs.putCalls(), feeds.updateCalls())
	}
	doc := readRepoIndex(t, objs, feeds, Registry{
		ID: h.reg.ID, Host: h.reg.Host, FeedOwnerAddress: h.reg.FeedOwnerAddress, DefaultStampBatchID: hex.EncodeToString(management[:]),
	})
	if entry := doc.Repos["team-private"]; entry.Stamp != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("repo stamp = %q, want dedicated batch", entry.Stamp)
	}
	duplicate, err := svc.CreateRepository(ctx, h.reg.OwnerUserID, h.reg.ID, RepositoryCreateRequest{
		Name: "team-private", Mode: "dedicated", SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "none",
	})
	if err != nil {
		t.Fatalf("duplicate dedicated error = %v, want idempotent success", err)
	}
	if duplicate.BatchID == nil || *duplicate.BatchID != hex.EncodeToString(dedicated[:]) {
		t.Fatalf("duplicate dedicated batch = %+v", duplicate.BatchID)
	}
	ops, _ = h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if len(ops) != 2 || h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("duplicate dedicated wrote again: ops=%d approve=%d create=%d",
			len(ops), h.txs.approveCalls, h.txs.createCalls)
	}
	if count := repoIndexWriteCounts(t, svc); count != (repoIndexWrites{puts: 1, intended: 1, feed: 1, confirmed: 1}) {
		t.Fatalf("duplicate dedicated index writes = %+v, want no additional writes", count)
	}
}
