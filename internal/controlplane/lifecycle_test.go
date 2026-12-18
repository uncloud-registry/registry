package controlplane

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
)

type lifecycleFunding struct {
	mu     sync.Mutex
	bzz    *big.Int
	native *big.Int
	err    error
	calls  int
}

func (f *lifecycleFunding) Balances(context.Context, common.Address) (chainpkg.Balances, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return chainpkg.Balances{}, f.err
	}
	return chainpkg.Balances{BZZ: new(big.Int).Set(f.bzz), Native: new(big.Int).Set(f.native)}, nil
}

func (f *lifecycleFunding) set(bzz, native *big.Int) {
	f.mu.Lock()
	f.bzz, f.native = bzz, native
	f.mu.Unlock()
}

type lifecycleQuotes struct {
	mu     sync.Mutex
	quote  quote.Quote
	err    error
	calls  int
	owner  common.Address
	inputs RegistryQuoteInputs
}

func (q *lifecycleQuotes) Quote(_ context.Context, owner common.Address, inputs RegistryQuoteInputs) (LifecycleQuote, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls++
	q.owner, q.inputs = owner, inputs
	if q.err != nil {
		return LifecycleQuote{}, q.err
	}
	out := quote.Quote{
		Depth:                  q.quote.Depth,
		UsableBytes:            q.quote.UsableBytes,
		InitialBalancePerChunk: new(big.Int).Set(q.quote.InitialBalancePerChunk),
		TotalBZZ:               new(big.Int).Set(q.quote.TotalBZZ),
		ApproveGas:             q.quote.ApproveGas,
		CreateGas:              q.quote.CreateGas,
		NativeGasCost:          new(big.Int).Set(q.quote.NativeGasCost),
		ValidUntil:             q.quote.ValidUntil,
	}
	return LifecycleQuote{Quote: out, GasFeeCap: big.NewInt(2), GasTipCap: big.NewInt(1)}, nil
}

type lifecycleDecoder struct {
	batchID [32]byte
	owner   *common.Address
	calls   int
}

func (d *lifecycleDecoder) DecodeBatchCreated(_ []types.Log, expected chainpkg.BatchCreatedExpectation) (chainpkg.BatchCreated, error) {
	d.calls++
	owner := expected.Owner
	if d.owner != nil {
		owner = *d.owner
	}
	return chainpkg.BatchCreated{
		BatchID:     d.batchID,
		Owner:       owner,
		Depth:       expected.Depth,
		BucketDepth: expected.BucketDepth,
		Immutable:   expected.Immutable,
	}, nil
}

type lifecycleHarness struct {
	store   *Store
	service *Service
	txs     *fakePostageTransactions
	network *fakeTransactionNetwork
	decoder *lifecycleDecoder
	exec    *ChainExecutor
	funding *lifecycleFunding
	quotes  *lifecycleQuotes
	worker  *LifecycleWorker
	ownerID int64
	now     time.Time
}

func newLifecycleHarness(t *testing.T) *lifecycleHarness {
	return newLifecycleHarnessAt(t, "")
}

func newLifecycleHarnessAt(t *testing.T, path string) *lifecycleHarness {
	t.Helper()
	ctx := context.Background()
	var store *Store
	var err error
	if path == "" {
		store = newChainOperationTestStore(t)
	} else {
		store, err = OpenSQLite(path)
		if err != nil {
			t.Fatalf("open lifecycle store: %v", err)
		}
		t.Cleanup(func() { _ = store.Close() })
	}
	cipher := newTestFeedKeyCipher(t)
	uploader := &memoryUploader{refs: map[string][]byte{}}
	feeds := &MemoryRegistryFeedStore{Feeds: map[string]string{}}
	service := &Service{
		Store: store, Tokens: newTestSessionManager(t),
		RegistryDomain: "uncloud-registry.com", FeedKeys: cipher,
		Publisher: &Publisher{Documents: uploader, Feeds: feeds, FeedsReader: feeds},
	}
	owner, _, err := service.RegisterUser(ctx, "lifecycle@example.com", "password123")
	if err != nil {
		t.Fatalf("register owner: %v", err)
	}
	signer, err := NewPostageTransactions(ChainTransactionConfig{
		ChainID: new(big.Int).SetUint64(testExecutorChainID), BZZToken: testBZZToken, PostageContract: testPostageContract,
	})
	if err != nil {
		t.Fatalf("postage transactions: %v", err)
	}
	txs := &fakePostageTransactions{signer: signer}
	network := &fakeTransactionNetwork{
		transactionKnown: true, receiptStatus: chainpkg.ReceiptSuccess, receiptBlock: 9,
		receiptLogs: []types.Log{{Address: testPostageContract}},
	}
	decoder := &lifecycleDecoder{batchID: testBatchID("lifecycle-batch")}
	exec, err := NewChainExecutor(store, service, txs, network, ChainExecutorConfig{
		ChainID: testExecutorChainID, BZZToken: testBZZToken, PostageContract: testPostageContract, BatchCreated: decoder,
		GasMarginBPS: 1000,
	})
	if err != nil {
		t.Fatalf("chain executor: %v", err)
	}
	funding := &lifecycleFunding{bzz: big.NewInt(1000), native: big.NewInt(1_000_000)}
	quotes := &lifecycleQuotes{quote: quote.Quote{
		Depth: 20, UsableBytes: 1 << 20,
		InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100),
		ApproveGas: 21000, CreateGas: 50000, NativeGasCost: big.NewInt(7),
		ValidUntil: time.Now().Add(time.Hour),
	}}
	now := time.Now().UTC()
	worker, err := NewLifecycleWorker(store, exec, quotes, funding, LifecycleWorkerConfig{Lease: time.Minute, Interval: time.Hour})
	if err != nil {
		t.Fatalf("lifecycle worker: %v", err)
	}
	h := &lifecycleHarness{
		store: store, service: service, txs: txs, network: network, decoder: decoder,
		exec: exec, funding: funding, quotes: quotes, worker: worker, ownerID: owner.ID, now: now,
	}
	worker.Now = func() time.Time { return h.now }
	return h
}

func (h *lifecycleHarness) advance(d time.Duration) {
	h.now = h.now.Add(d)
}

func (h *lifecycleHarness) create(t *testing.T, slug string) Registry {
	t.Helper()
	created, err := h.service.CreateRegistryWithQuote(context.Background(), h.ownerID, slug, slug+".eth", false, RegistryQuoteInputs{
		SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "medium",
	})
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	return created.Registry
}

func (h *lifecycleHarness) registry(t *testing.T, id int64) Registry {
	t.Helper()
	reg, err := h.store.FindRegistryByID(context.Background(), id)
	if err != nil {
		t.Fatalf("find registry: %v", err)
	}
	return reg
}

func TestLifecycleCreationIsIdentityOnly(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "created")
	if reg.ProvisioningState != LifecycleStateCreated {
		t.Fatalf("state = %q, want created", reg.ProvisioningState)
	}
	if reg.DefaultStampBatchID != "" {
		t.Fatalf("creation set a batch: %q", reg.DefaultStampBatchID)
	}
	if !reg.FeedKeySet {
		t.Fatal("creation must seal the feed key")
	}
	if reg.QuoteSizeBytes == nil || *reg.QuoteSizeBytes != 1<<20 || reg.QuoteDurationDays == nil || *reg.QuoteDurationDays != 30 || reg.QuoteRedundancy == nil || *reg.QuoteRedundancy != "medium" {
		t.Fatalf("quote inputs not persisted: %+v", reg)
	}
	for table, want := range map[string]int{"registry_publication_jobs": 0, "stamp_batches": 0, "feed_created": 0, "chain_operations": 0} {
		var n int
		if err := h.store.DB.QueryRow(`select count(*) from ` + table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		if n != want {
			t.Fatalf("%s rows = %d, want %d", table, n, want)
		}
	}
}

func TestLifecycleClaimIsExclusiveAndExpires(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "claim")
	ctx := context.Background()

	c1, ok, err := h.store.ClaimLifecycleRegistry(ctx, h.now, time.Minute)
	if err != nil || !ok || c1.RegistryID != reg.ID {
		t.Fatalf("first claim = %+v/%v/%v", c1, ok, err)
	}
	if _, ok, err := h.store.ClaimLifecycleRegistry(ctx, h.now, time.Minute); err != nil || ok {
		t.Fatalf("live claim must be invisible, ok=%v err=%v", ok, err)
	}
	if err := h.store.TransitionRegistryLifecycle(ctx, c1, LifecycleStateCreated, LifecycleStateAwaitingFunds); err != nil {
		t.Fatalf("transition under live claim: %v", err)
	}
	c2, ok, err := h.store.ClaimLifecycleRegistry(ctx, h.now.Add(2*time.Minute), time.Minute)
	if err != nil || !ok || c2.RegistryID != reg.ID {
		t.Fatalf("stale claim must be reclaimable, got %+v/%v/%v", c2, ok, err)
	}
	if c1.Token == c2.Token {
		t.Fatal("reclaim must mint a new fencing token")
	}
	if err := h.store.TransitionRegistryLifecycle(ctx, c1, LifecycleStateAwaitingFunds, LifecycleStateFunded); !errors.Is(err, ErrLifecycleClaimLost) {
		t.Fatalf("stale token transition = %v, want ErrLifecycleClaimLost", err)
	}
	if err := h.store.TransitionRegistryLifecycle(ctx, c2, LifecycleStateAwaitingFunds, LifecycleStateFunded); err != nil {
		t.Fatalf("new token transition: %v", err)
	}
}

func TestLifecycleRejectsIllegalTransitions(t *testing.T) {
	h := newLifecycleHarness(t)
	h.create(t, "illegal")
	claim, ok, err := h.store.ClaimLifecycleRegistry(context.Background(), h.now, time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if err := h.store.TransitionRegistryLifecycle(context.Background(), claim, LifecycleStateCreated, LifecycleStateFunded); !errors.Is(err, ErrLifecycleState) {
		t.Fatalf("created->funded = %v, want ErrLifecycleState", err)
	}
	if err := h.store.TransitionRegistryLifecycle(context.Background(), claim, LifecycleStateCreated, LifecycleStatePublishing); !errors.Is(err, ErrLifecycleState) {
		t.Fatalf("created->publishing = %v, want ErrLifecycleState", err)
	}
}

func TestLifecycleUnderfundedRegistryWaits(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "underfunded")
	h.funding.set(big.NewInt(99), big.NewInt(1000))
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateAwaitingFunds {
		t.Fatalf("state = %q, want awaiting_funds", got)
	}
	if h.txs.approveCalls != 0 || h.txs.createCalls != 0 {
		t.Fatalf("underfunded registry spent: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
}

func TestLifecycleInsufficientNativeGasWaits(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "native")
	h.funding.set(big.NewInt(1000), big.NewInt(6))
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	if got := h.registry(t, reg.ID).ProvisioningState; got != LifecycleStateAwaitingFunds {
		t.Fatalf("state = %q, want awaiting_funds", got)
	}
}

func TestLifecycleInvalidQuoteInputsRemainTerminal(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "invalid-quote")
	if _, err := h.store.DB.ExecContext(context.Background(), `update registries set feed_owner_address = ? where id = ?`, "not-an-address", reg.ID); err != nil {
		t.Fatalf("corrupt quote inputs: %v", err)
	}
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStateFailed || got.Retryable || got.RetryFromState == nil || *got.RetryFromState != LifecycleStateAwaitingFunds {
		t.Fatalf("invalid quote failure projection = %+v", got)
	}
	if err := h.store.RetryRegistryLifecycle(context.Background(), reg.ID); !errors.Is(err, ErrLifecycleState) {
		t.Fatalf("invalid quote unexpectedly retryable: %v", err)
	}
}

func TestLifecycleChainUnavailableStaysBuyingAndReconcilesDurableOperation(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "chaindown")
	h.network.receiptErr = errors.New("rpc unavailable")
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once must release transient chain uncertainty: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStateBuying || got.Retryable || got.RetryFromState != nil {
		t.Fatalf("transient failure projection = %+v", got)
	}
	if got.DefaultStampBatchID != "" {
		t.Fatalf("unconfirmed chain failure committed a batch: %q", got.DefaultStampBatchID)
	}
	operations, err := h.store.ListChainOperationsForRegistry(context.Background(), reg.ID)
	if err != nil || len(operations) != 1 || operations[0].Status != ChainOperationStatusBroadcast {
		t.Fatalf("durable operation after uncertainty = %+v, err=%v; want one broadcast row", operations, err)
	}
	raw := append([]byte(nil), operations[0].RawTransaction...)
	h.advance(2 * time.Minute)
	h.network.receiptErr = nil
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("automatic reconciliation run: %v", err)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("retry state = %q, want publishing", got.ProvisioningState)
	}
	operations, err = h.store.ListChainOperationsForRegistry(context.Background(), reg.ID)
	if err != nil || len(operations) != 2 || operations[0].Status != ChainOperationStatusConfirmed || operations[1].Status != ChainOperationStatusConfirmed {
		t.Fatalf("operations after reconciliation = %+v, err=%v; want approve/create confirmed", operations, err)
	}
	if !bytes.Equal(raw, operations[0].RawTransaction) {
		t.Fatal("reconciliation changed the persisted approve transaction bytes")
	}
	if h.txs.approveCalls != 1 {
		t.Fatalf("reconciliation re-signed approve transaction: calls=%d", h.txs.approveCalls)
	}
}

func TestLifecyclePurchasesExactlyOnceAndLeavesPublicationToReconciler(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "happy")
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("state = %q, want publishing", got.ProvisioningState)
	}
	if got.DefaultStampBatchID == "" || got.DefaultStampBatchID == "lifecycle-batch" {
		t.Fatalf("default batch is not the canonical hex identity: %q", got.DefaultStampBatchID)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("approve=%d create=%d, want exactly one each", h.txs.approveCalls, h.txs.createCalls)
	}
	var batchRows, jobs int
	if err := h.store.DB.QueryRow(`select count(*) from stamp_batches where registry_id = ?`, reg.ID).Scan(&batchRows); err != nil {
		t.Fatalf("count batches: %v", err)
	}
	if err := h.store.DB.QueryRow(`select count(*) from registry_publication_jobs where registry_id = ?`, reg.ID).Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if batchRows != 1 || jobs != 3 {
		t.Fatalf("batch rows=%d jobs=%d, want 1/3", batchRows, jobs)
	}
	// A duplicate worker pass over publishing must not buy again or mark ready.
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("duplicate run: %v", err)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("duplicate run spent again: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("duplicate run changed state to %q", got.ProvisioningState)
	}
	// Only the reconciler may cross to ready after verifying all three jobs.
	rec, err := h.service.NewReconciler()
	if err != nil {
		t.Fatalf("reconciler: %v", err)
	}
	rec.Lease = time.Minute
	if err := rec.RunOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStateReady {
		t.Fatalf("state = %q, want ready after verified publication", got.ProvisioningState)
	}
}

func TestLifecycleCrashAfterConfirmedCreateCommitsOnRestart(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "crash")
	if _, err := h.store.DB.Exec(`create trigger lifecycle_abort_batch before insert on stamp_batches
		when new.registry_id = ` + fmt.Sprint(reg.ID) + ` begin select raise(abort, 'injected commit crash'); end`); err != nil {
		t.Fatalf("install crash trigger: %v", err)
	}
	if err := h.worker.RunOnce(context.Background()); err == nil {
		t.Fatal("expected the injected commit crash to surface")
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStateBuying {
		t.Fatalf("state after crash = %q, want buying", got.ProvisioningState)
	}
	if h.txs.createCalls != 1 {
		t.Fatalf("create calls = %d, want 1", h.txs.createCalls)
	}
	if _, err := h.store.DB.Exec(`drop trigger lifecycle_abort_batch`); err != nil {
		t.Fatalf("drop crash trigger: %v", err)
	}
	estimates := h.network.estimateCalls
	h.network.estimateErr = errors.New("replay must not estimate")
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("restart run: %v", err)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("restart re-signed: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
	if h.network.estimateCalls != estimates {
		t.Fatalf("restart re-estimated createBatch: %d -> %d", estimates, h.network.estimateCalls)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("state after restart = %q, want publishing", got.ProvisioningState)
	}
}

func TestLifecycleRevertedCreateFailsRetryablyAndRetryStartsNewAttempt(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "revert")
	h.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call <= 1 {
			return chainpkg.ReceiptSuccess
		}
		return chainpkg.ReceiptReverted
	}
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStateFailed {
		t.Fatalf("state = %q, want failed", got.ProvisioningState)
	}
	if !got.Retryable || got.FailureReason == nil || got.RetryFromState == nil || *got.RetryFromState != LifecycleStateBuying {
		t.Fatalf("bad failure projection: %+v", got)
	}
	approve, create := h.txs.approveCalls, h.txs.createCalls
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("failed registry must remain idle before explicit retry: %v", err)
	}
	if h.txs.approveCalls != approve || h.txs.createCalls != create {
		t.Fatalf("failed registry retried on chain: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
	if err := h.store.RetryRegistryLifecycle(context.Background(), reg.ID); err != nil {
		t.Fatalf("retry lifecycle: %v", err)
	}
	var authorized int
	if err := h.store.DB.QueryRow(`select replacement_authorized from registries where id = ?`, reg.ID).Scan(&authorized); err != nil {
		t.Fatalf("read replacement authorization: %v", err)
	}
	if authorized != 1 {
		t.Fatalf("replacement authorization = %d, want exactly one", authorized)
	}
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus { return chainpkg.ReceiptSuccess }
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("safe retry run: %v", err)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("safe retry state = %q, want publishing", got.ProvisioningState)
	}
	operations, err := h.store.ListChainOperationsForRegistry(context.Background(), reg.ID)
	if err != nil || len(operations) != 3 || operations[1].Status != ChainOperationStatusFailed || operations[2].Status != ChainOperationStatusConfirmed {
		t.Fatalf("operations after safe retry = %+v, err=%v; want approve, failed create, confirmed create", operations, err)
	}
	if err := h.store.DB.QueryRow(`select replacement_authorized from registries where id = ?`, reg.ID).Scan(&authorized); err != nil {
		t.Fatalf("read consumed replacement authorization: %v", err)
	}
	if authorized != 0 {
		t.Fatalf("replacement authorization after reservation = %d, want 0", authorized)
	}
	approve, create = h.txs.approveCalls, h.txs.createCalls
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("post-replacement worker run: %v", err)
	}
	if h.txs.approveCalls != approve || h.txs.createCalls != create {
		t.Fatalf("post-replacement worker duplicated chain work: approve=%d/%d create=%d/%d", h.txs.approveCalls, approve, h.txs.createCalls, create)
	}
}

func TestLifecycleReplacementReservationConsumptionResumesPersistedOperation(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "replacement-resume")
	h.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call <= 1 {
			return chainpkg.ReceiptSuccess
		}
		return chainpkg.ReceiptReverted
	}
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("initial run: %v", err)
	}
	if err := h.store.RetryRegistryLifecycle(context.Background(), reg.ID); err != nil {
		t.Fatalf("retry lifecycle: %v", err)
	}
	persisted, ok, err := h.exec.PersistedCreate(context.Background(), reg.ID)
	if err != nil || !ok {
		t.Fatalf("persisted failed create = %+v/%v", persisted, err)
	}
	replacement, err := h.store.ReserveChainOperation(context.Background(), reg.ID, ChainOperationKindBuy, ChainOperationStepCreate)
	if err != nil {
		t.Fatalf("reserve replacement: %v", err)
	}
	var authorized int
	if err := h.store.DB.QueryRow(`select replacement_authorized from registries where id = ?`, reg.ID).Scan(&authorized); err != nil {
		t.Fatalf("read consumed authorization: %v", err)
	}
	if authorized != 0 {
		t.Fatalf("authorization after durable reservation = %d, want 0", authorized)
	}
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus { return chainpkg.ReceiptSuccess }
	if _, _, err := h.exec.ExecuteCreateBatchExact(context.Background(), replacement.ID, reg.ID, persisted.Request); err != nil {
		t.Fatalf("resume persisted replacement: %v", err)
	}
	if err := h.store.DB.QueryRow(`select replacement_authorized from registries where id = ?`, reg.ID).Scan(&authorized); err != nil {
		t.Fatalf("read authorization after resume: %v", err)
	}
	if authorized != 0 {
		t.Fatalf("authorization after resume = %d, want 0", authorized)
	}
}

func TestLifecycleCrashAfterFailedReceiptDoesNotReplaceBeforeExplicitRetry(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "failed-receipt-crash")
	h.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call <= 1 {
			return chainpkg.ReceiptSuccess
		}
		return chainpkg.ReceiptReverted
	}
	if _, err := h.store.DB.Exec(`create trigger lifecycle_abort_failed_projection before update of provisioning_state on registries
		when new.provisioning_state = 'failed'
		begin select raise(abort, 'injected lifecycle projection crash'); end`); err != nil {
		t.Fatalf("install crash trigger: %v", err)
	}
	if err := h.worker.RunOnce(context.Background()); err == nil {
		t.Fatal("expected crash between failed receipt persistence and lifecycle projection")
	}
	if _, err := h.store.DB.Exec(`drop trigger lifecycle_abort_failed_projection`); err != nil {
		t.Fatalf("drop crash trigger: %v", err)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStateBuying {
		t.Fatalf("state after crash = %q, want buying", got.ProvisioningState)
	}
	approve, create := h.txs.approveCalls, h.txs.createCalls
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("restart projection: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStateFailed || !got.Retryable {
		t.Fatalf("restart state = %+v, want retryable failed", got)
	}
	if h.txs.approveCalls != approve || h.txs.createCalls != create {
		t.Fatalf("restart created replacement: approve=%d/%d create=%d/%d", h.txs.approveCalls, approve, h.txs.createCalls, create)
	}
	operations, err := h.store.ListChainOperationsForRegistry(context.Background(), reg.ID)
	if err != nil || len(operations) != 2 || operations[1].Status != ChainOperationStatusFailed {
		t.Fatalf("operations after restart = %+v, err=%v; want one failed create and no replacement", operations, err)
	}
}

func TestLifecycleWrongOwnerBatchNeverCommits(t *testing.T) {
	h := newLifecycleHarness(t)
	reg := h.create(t, "wrongowner")
	other := common.HexToAddress("0x3333333333333333333333333333333333333333")
	h.decoder.owner = &other
	if err := h.worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	got := h.registry(t, reg.ID)
	if got.ProvisioningState != LifecycleStateFailed || got.Retryable || got.RetryFromState == nil || *got.RetryFromState != LifecycleStateBuying {
		t.Fatalf("wrong-owner invariant failure projection = %+v", got)
	}
	var batchRows int
	if err := h.store.DB.QueryRow(`select count(*) from stamp_batches`).Scan(&batchRows); err != nil {
		t.Fatalf("count batches: %v", err)
	}
	if batchRows != 0 {
		t.Fatalf("wrong-owner batch wrote %d stamp_batches", batchRows)
	}
}

func TestLifecycleConcurrentWorkersBuyOnce(t *testing.T) {
	h := newLifecycleHarness(t)
	h.create(t, "concurrent")
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- h.worker.RunOnce(context.Background())
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent run: %v", err)
		}
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("concurrent workers spent: approve=%d create=%d", h.txs.approveCalls, h.txs.createCalls)
	}
}
