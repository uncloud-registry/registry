package controlplane

import (
	"bytes"
	"context"
	"encoding/hex"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/beeharness"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// TestTask410LifecycleRestartReceiptRecovery is the durable lifecycle boundary:
// the first graph is closed, including its SQLite handle, and every lifecycle
// dependency used after the boundary is newly constructed.
func TestTask410LifecycleRestartReceiptRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "lifecycle.sqlite")
	h := newLifecycleHarnessAt(t, dbPath)
	h.network.receiptStatus = chainReceiptPendingForTask410()
	reg := h.create(t, "restart-pending")
	if err := h.worker.RunOnce(ctx); err != nil {
		t.Fatalf("pending lifecycle pass: %v", err)
	}
	pending, found, err := h.store.ActiveChainOperation(ctx, reg.ID)
	if err != nil || !found {
		t.Fatalf("pending operation lookup: found=%v err=%v", found, err)
	}
	if pending.Status != ChainOperationStatusBroadcast || pending.Nonce == nil || len(pending.RawTransaction) == 0 || pending.TransactionHash == nil {
		t.Fatalf("pending receipt did not persist signed material: %+v", pending)
	}
	firstNonce, firstRaw, firstHash := *pending.Nonce, append([]byte(nil), pending.RawTransaction...), *pending.TransactionHash
	pendingReg, err := h.store.FindRegistryByID(ctx, reg.ID)
	if err != nil || pendingReg.ProvisioningState != LifecycleStateBuying {
		t.Fatalf("pending receipt state=%q err=%v", pendingReg.ProvisioningState, err)
	}
	approveBefore, createBefore := h.txs.approveCalls, h.txs.createCalls
	if err := h.store.Close(); err != nil {
		t.Fatalf("close lifecycle store: %v", err)
	}

	// Reconstruct the store, service, network, signer/executor, worker, and
	// public HTTP handler. None of these objects is carried across the boundary.
	store2, service2, txs2, network2, worker2 := newTask410LifecycleGraph(t, dbPath, "task410-restarted-batch")
	defer store2.Close()
	network2.receiptStatus = chainReceiptSuccessForTask410()
	network2.receiptLogs = []types.Log{{Address: testPostageContract}}
	claim, ok, err := store2.ClaimLifecycleRegistry(ctx, h.now.Add(2*time.Minute), time.Minute)
	if err != nil || !ok {
		t.Fatalf("stale lifecycle lease did not recover after reopen: ok=%v err=%v", ok, err)
	}
	if err := store2.ReleaseLifecycleClaim(ctx, claim, h.now.Add(2*time.Minute)); err != nil {
		t.Fatalf("release recovered lifecycle lease: %v", err)
	}
	worker2.Now = func() time.Time { return h.now.Add(3 * time.Minute) }
	if err := worker2.RunOnce(ctx); err != nil {
		t.Fatalf("restarted pending reconciliation: %v", err)
	}
	if err := worker2.RunOnce(ctx); err != nil {
		t.Fatalf("restarted create reconciliation: %v", err)
	}
	if err := worker2.RunOnce(ctx); err != nil {
		t.Fatalf("restarted create completion: %v", err)
	}
	confirmed, err := store2.ListChainOperationsForRegistry(ctx, reg.ID)
	if err != nil || len(confirmed) != 2 {
		t.Fatalf("restarted lifecycle operations: %d/%v", len(confirmed), err)
	}
	if confirmed[0].Nonce == nil || *confirmed[0].Nonce != firstNonce || !bytes.Equal(confirmed[0].RawTransaction, firstRaw) || confirmed[0].TransactionHash == nil || *confirmed[0].TransactionHash != firstHash {
		t.Fatalf("restart changed persisted approve transaction: %+v", confirmed[0])
	}
	if txs2.approveCalls != 0 || txs2.createCalls != 1 {
		t.Fatalf("restart allocated duplicate approve/create: approve=%d create=%d", txs2.approveCalls, txs2.createCalls)
	}
	if h.txs.approveCalls != approveBefore || h.txs.createCalls != createBefore {
		t.Fatalf("old transaction dependency was reused: approve=%d/%d create=%d/%d", h.txs.approveCalls, approveBefore, h.txs.createCalls, createBefore)
	}
	readyReg, err := store2.FindRegistryByID(ctx, reg.ID)
	if err != nil || readyReg.ProvisioningState != LifecycleStatePublishing {
		if debugOps, debugErr := store2.ListChainOperationsForRegistry(ctx, reg.ID); debugErr == nil {
			for _, debugOp := range debugOps {
				t.Logf("restart op id=%d step=%s status=%s receipt=%v failure=%v", debugOp.ID, debugOp.Step, debugOp.Status, debugOp.ReceiptStatus, debugOp.FailureReason)
			}
		}
		network2.mu.Lock()
		t.Logf("restart network broadcasts=%d receipts=%d transactions=%d", network2.broadcastCalls, network2.receiptCalls, network2.transactionCalls)
		network2.mu.Unlock()
		reason := ""
		if readyReg.FailureReason != nil {
			reason = *readyReg.FailureReason
		}
		t.Fatalf("restarted lifecycle did not converge to publishing: state=%q retryable=%v reason=%q err=%v", readyReg.ProvisioningState, readyReg.Retryable, reason, err)
	}

	// Independently exercise confirmed-revert recovery and the explicit public
	// retry route. The retry authorizes one replacement approve; create remains
	// exactly once after the replacement succeeds.
	network2.receiptStatus = chainReceiptRevertedForTask410()
	failedReg := service2CreateTask410Registry(t, service2)
	worker2.Now = func() time.Time { return h.now.Add(3 * time.Minute) }
	if err := worker2.RunOnce(ctx); err != nil {
		t.Fatalf("reverted lifecycle pass: %v", err)
	}
	failed, err := store2.FindRegistryByID(ctx, failedReg.ID)
	if err != nil || failed.ProvisioningState != LifecycleStateFailed || !failed.Retryable {
		t.Fatalf("reverted receipt state=%q retryable=%v err=%v", failed.ProvisioningState, failed.Retryable, err)
	}
	if err := store2.Close(); err != nil {
		t.Fatalf("close reverted lifecycle store: %v", err)
	}
	store3, service3, txs3, network3, worker3 := newTask410LifecycleGraph(t, dbPath, "task410-reverted-batch")
	defer store3.Close()
	network3.receiptStatus = chainReceiptSuccessForTask410()
	network3.receiptLogs = []types.Log{{Address: testPostageContract}}
	public := NewHTTPServer(service3, authSubjectResolverForTask410(service3))
	token := publicJSONToken(t, service3, http.MethodPost, "/api/auth/login", map[string]string{"email": "lifecycle@example.com", "password": "password123"})
	retry := callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(failedReg.ID, 10)+"/retry", token, "")
	if retry.Code != http.StatusAccepted {
		t.Fatalf("explicit HTTP retry status=%d", retry.Code)
	}
	worker3.Now = func() time.Time { return h.now.Add(4 * time.Minute) }
	if err := worker3.RunOnce(ctx); err != nil {
		t.Fatalf("restarted authorized replacement: %v", err)
	}
	if err := worker3.RunOnce(ctx); err != nil {
		t.Fatalf("restarted authorized replacement completion: %v", err)
	}
	ops, err := store3.ListChainOperationsForRegistry(ctx, failedReg.ID)
	if err != nil || len(ops) != 3 {
		t.Fatalf("replacement operation history: %d/%v", len(ops), err)
	}
	if ops[0].Step != ChainOperationStepApprove || ops[0].Status != ChainOperationStatusFailed || ops[1].Step != ChainOperationStepApprove || ops[1].Status != ChainOperationStatusConfirmed || ops[2].Step != ChainOperationStepCreate || ops[2].Status != ChainOperationStatusConfirmed {
		t.Fatalf("unexpected replacement operations: %+v", ops)
	}
	if txs3.approveCalls != 1 || txs3.createCalls != 1 {
		t.Fatalf("replacement allocated wrong transactions: approve=%d create=%d", txs3.approveCalls, txs3.createCalls)
	}
	if len(ops[1].RawTransaction) == 0 || ops[1].TransactionHash == nil || ops[1].Nonce == nil {
		t.Fatal("authorized replacement lacks durable signed material")
	}
	finalReg, err := store3.FindRegistryByID(ctx, failedReg.ID)
	if err != nil || finalReg.ProvisioningState != LifecycleStatePublishing {
		if debugOps, debugErr := store3.ListChainOperationsForRegistry(ctx, failedReg.ID); debugErr == nil {
			for _, debugOp := range debugOps {
				t.Logf("replacement op id=%d step=%s status=%s receipt=%v failure=%v", debugOp.ID, debugOp.Step, debugOp.Status, debugOp.ReceiptStatus, debugOp.FailureReason)
			}
		}
		reason := ""
		if finalReg.FailureReason != nil {
			reason = *finalReg.FailureReason
		}
		t.Fatalf("restarted replacement did not converge: state=%q retryable=%v reason=%q err=%v", finalReg.ProvisioningState, finalReg.Retryable, reason, err)
	}
}

// TestTask410TopUpCloseReopenAcceptance is the public-API durability boundary
// for a top-up: the first graph leaves the exact signed top-up pending, then
// the database and every runtime dependency are closed and rebuilt before the
// HTTP retry reconciles it.
func TestTask410TopUpCloseReopenAcceptance(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "topup-restart.sqlite")
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)

	first := newTask410TopUpGraph(t, dbPath, now, true)
	first.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call == 1 { // approve confirms; the top-up receipt remains pending.
			return chainpkg.ReceiptSuccess
		}
		return chainpkg.ReceiptPending
	}
	batchHex := hex.EncodeToString(first.batch[:])
	path := "/api/v1/registries/" + strconv.FormatInt(first.registry.ID, 10) + "/stamps/" + batchHex + "/topup"
	status, _ := task410TopUpHTTP(t, first.public, first.tokens, first.session, path, `{"days":30}`)
	if status != http.StatusConflict {
		t.Fatalf("pending public top-up status=%d, want %d", status, http.StatusConflict)
	}

	pendingOps, err := first.store.ListChainOperationsForRegistry(ctx, first.registry.ID)
	if err != nil || len(pendingOps) != 2 {
		t.Fatalf("pending operations=%d err=%v, want approve and top-up", len(pendingOps), err)
	}
	approve, topUp := pendingOps[0], pendingOps[1]
	if approve.Step != ChainOperationStepApprove || approve.Status != ChainOperationStatusConfirmed {
		t.Fatalf("approve operation = %+v", approve)
	}
	if topUp.Step != ChainOperationStepTopUp || topUp.Status != ChainOperationStatusBroadcast || topUp.Nonce == nil || len(topUp.RawTransaction) == 0 || topUp.TransactionHash == nil {
		t.Fatalf("pending top-up did not durably retain signed material: %+v", topUp)
	}
	operationID := topUp.ID
	nonce, raw, hash := *topUp.Nonce, append([]byte(nil), topUp.RawTransaction...), *topUp.TransactionHash
	expiryBefore := task410BatchExpiry(t, first.store, first.registry.ID, first.batch)
	if first.txs.approveCalls != 1 || first.txs.topUpCalls != 1 {
		t.Fatalf("initial transaction calls approve=%d topup=%d, want 1/1", first.txs.approveCalls, first.txs.topUpCalls)
	}
	if err := first.store.Close(); err != nil {
		t.Fatalf("close first top-up graph: %v", err)
	}

	second := newTask410TopUpGraph(t, dbPath, now, false)
	status, _ = task410TopUpHTTP(t, second.public, second.tokens, second.session, path, `{"days":30}`)
	if status != http.StatusAccepted {
		t.Fatalf("reconciled public top-up status=%d, want %d", status, http.StatusAccepted)
	}
	completed, err := second.store.GetChainOperation(ctx, operationID)
	if err != nil || completed.Status != ChainOperationStatusConfirmed {
		t.Fatalf("reconciled operation=%+v err=%v", completed, err)
	}
	if completed.Nonce == nil || *completed.Nonce != nonce || !bytes.Equal(completed.RawTransaction, raw) || completed.TransactionHash == nil || *completed.TransactionHash != hash {
		t.Fatalf("reconciliation changed operation identity: %+v", completed)
	}
	expiryAfter := task410BatchExpiry(t, second.store, second.registry.ID, second.batch)
	if !expiryAfter.Equal(expiryBefore.Add(30 * 24 * time.Hour)) {
		t.Fatalf("expiry after reconciliation=%s, want %s", expiryAfter, expiryBefore.Add(30*24*time.Hour))
	}
	if first.txs.approveCalls+second.txs.approveCalls != 1 || first.txs.topUpCalls+second.txs.topUpCalls != 1 {
		t.Fatalf("aggregate transaction calls approve=%d topup=%d, want 1/1", first.txs.approveCalls+second.txs.approveCalls, first.txs.topUpCalls+second.txs.topUpCalls)
	}
	if second.txs.approveCalls != 0 || second.txs.topUpCalls != 0 {
		t.Fatalf("restart re-signed a durable transaction: approve=%d topup=%d", second.txs.approveCalls, second.txs.topUpCalls)
	}
	if err := second.store.Close(); err != nil {
		t.Fatalf("close second top-up graph: %v", err)
	}

	third := newTask410TopUpGraph(t, dbPath, now, false)
	status, _ = task410TopUpHTTP(t, third.public, third.tokens, third.session, path, `{"days":30}`)
	if status != http.StatusAccepted {
		t.Fatalf("idempotent public top-up status=%d, want %d", status, http.StatusAccepted)
	}
	if got := task410BatchExpiry(t, third.store, third.registry.ID, third.batch); !got.Equal(expiryAfter) {
		t.Fatalf("expiry advanced on replay: got %s, want %s", got, expiryAfter)
	}
	if third.txs.approveCalls != 0 || third.txs.topUpCalls != 0 {
		t.Fatalf("replay allocated duplicate transactions: approve=%d topup=%d", third.txs.approveCalls, third.txs.topUpCalls)
	}
	if err := third.store.Close(); err != nil {
		t.Fatalf("close final top-up graph: %v", err)
	}
}

type task410TopUpGraph struct {
	store    *Store
	service  *Service
	public   http.Handler
	tokens   *auth.SessionTokenManager
	txs      *fakePostageTransactions
	network  *fakeTransactionNetwork
	registry Registry
	batch    [32]byte
	session  string
}

func newTask410TopUpGraph(t *testing.T, path string, now time.Time, register bool) task410TopUpGraph {
	t.Helper()
	ctx := context.Background()
	store, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("open top-up graph: %v", err)
	}
	tokens := newTestSessionManager(t)
	service := &Service{Store: store, Tokens: tokens, RegistryDomain: "task410.test", FeedKeys: newTestFeedKeyCipher(t), BlockTime: 12 * time.Second, StorageNow: func() time.Time { return now }}
	var owner User
	var session string
	if register {
		owner, session, err = service.RegisterUser(ctx, "task410-topup@example.test", "password123")
		if err != nil {
			t.Fatalf("register top-up owner: %v", err)
		}
	} else {
		owner, err = store.FindUserByEmail(ctx, "task410-topup@example.test")
		if err != nil {
			t.Fatalf("find reopened top-up owner: %v", err)
		}
		session, err = tokens.Issue("user:"+strconv.FormatInt(owner.ID, 10), time.Hour)
		if err != nil {
			t.Fatalf("issue reopened session: %v", err)
		}
	}
	key := bytes.Repeat([]byte{0x21}, 32)
	registry, err := store.FindRegistryByID(ctx, 1)
	if register {
		priv, keyErr := ethcrypto.ToECDSA(key)
		if keyErr != nil {
			t.Fatalf("derive top-up owner key: %v", keyErr)
		}
		registry, err = store.CreateRegistry(ctx, Registry{Slug: "task410-topup", Host: "task410-topup.test", ENSName: "task410-topup.eth", OwnerUserID: owner.ID, FeedOwnerAddress: strings.ToLower(ethcrypto.PubkeyToAddress(priv.PublicKey).Hex())}, service.FeedKeys, key)
		if err == nil {
			_, err = store.CreateMembership(ctx, Membership{RegistryID: registry.ID, UserID: owner.ID, Role: RoleAdmin, CanPull: true, CanPush: true})
		}
	}
	if err != nil {
		t.Fatalf("top-up registry: %v", err)
	}
	batch := testBatchID("task410-topup-restart")
	if register {
		expires := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
		insertStampBatch(t, store.DB, batch, registry.ID, 20, &expires)
		if _, err := store.DB.Exec(`update registries set default_stamp_batch_id=? where id=?`, batch[:], registry.ID); err != nil {
			t.Fatalf("set default top-up batch: %v", err)
		}
	} else {
		registry, err = store.FindRegistryByID(ctx, registry.ID)
		if err != nil {
			t.Fatalf("reload top-up registry: %v", err)
		}
	}
	chain := &storageChain{batches: map[[32]byte]chainpkg.BatchState{batch: {Owner: common.HexToAddress(registry.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true, NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(100)}}, economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	signer, err := NewPostageTransactions(ChainTransactionConfig{ChainID: new(big.Int).SetUint64(testExecutorChainID), BZZToken: testBZZToken, PostageContract: testPostageContract})
	if err != nil {
		t.Fatalf("top-up signer: %v", err)
	}
	txs := &fakePostageTransactions{signer: signer}
	network := &fakeTransactionNetwork{transactionKnown: true, receiptStatus: chainpkg.ReceiptSuccess, receiptBlock: 11}
	exec, err := NewChainExecutor(store, service, txs, network, ChainExecutorConfig{ChainID: testExecutorChainID, BZZToken: testBZZToken, PostageContract: testPostageContract})
	if err != nil {
		t.Fatalf("top-up executor: %v", err)
	}
	quotes := &storageQuoteSource{pricing: TopUpPricing{AmountPerChunk: big.NewInt(100), TotalBZZ: new(big.Int).Lsh(big.NewInt(100), 20), NativeGasCost: big.NewInt(5), LastPrice: big.NewInt(10), ApproveGas: 21000, TopUpGas: 22000, GasFeeCap: big.NewInt(20), GasTipCap: big.NewInt(1), ValidUntil: now.Add(2 * time.Minute)}}
	funding := &storageFunding{balances: chainpkg.Balances{Native: big.NewInt(1_000_000), BZZ: new(big.Int).Lsh(big.NewInt(1000), 20)}}
	service.ChainExecutor, service.TopUpQuotes, service.Funding = exec, quotes, funding
	service.Postage = chain
	service.Stamps = stamper.NewService(store.DB, stamper.Options{})
	return task410TopUpGraph{store: store, service: service, public: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), tokens: tokens, txs: txs, network: network, registry: registry, batch: batch, session: session}
}

func task410TopUpHTTP(t *testing.T, h http.Handler, tokens *auth.SessionTokenManager, session, path, body string) (int, []byte) {
	t.Helper()
	claims, err := tokens.Verify(session)
	if err != nil {
		t.Fatalf("verify top-up session: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
	req.Header.Set("X-CSRF-Token", claims.CSRF)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, append([]byte(nil), rec.Body.Bytes()...)
}

func task410BatchExpiry(t *testing.T, store *Store, registryID int64, batch [32]byte) time.Time {
	t.Helper()
	var raw string
	if err := store.DB.QueryRow(`select expires_at from stamp_batches where registry_id=? and batch_id=?`, registryID, batch[:]).Scan(&raw); err != nil {
		t.Fatalf("read top-up expiry: %v", err)
	}
	expires, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		t.Fatalf("parse top-up expiry %q: %v", raw, err)
	}
	return expires
}

func newTask410LifecycleGraph(t *testing.T, path, batchLabel string) (*Store, *Service, *fakePostageTransactions, *fakeTransactionNetwork, *LifecycleWorker) {
	t.Helper()
	store, err := OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopen lifecycle store: %v", err)
	}
	service := &Service{Store: store, Tokens: newTestSessionManager(t), RegistryDomain: "uncloud-registry.com", FeedKeys: newTestFeedKeyCipher(t), LifecycleProvisioningAvailable: true}
	signer, err := NewPostageTransactions(ChainTransactionConfig{ChainID: new(big.Int).SetUint64(testExecutorChainID), BZZToken: testBZZToken, PostageContract: testPostageContract})
	if err != nil {
		t.Fatalf("reconstruct transaction signer: %v", err)
	}
	txs := &fakePostageTransactions{signer: signer}
	network := &fakeTransactionNetwork{transactionKnown: true, receiptStatus: chainpkg.ReceiptSuccess, receiptBlock: 11}
	decoder := &lifecycleDecoder{batchID: testBatchID(batchLabel)}
	exec, err := NewChainExecutor(store, service, txs, network, ChainExecutorConfig{ChainID: testExecutorChainID, BZZToken: testBZZToken, PostageContract: testPostageContract, BatchCreated: decoder})
	if err != nil {
		t.Fatalf("reconstruct chain executor: %v", err)
	}
	quotes := &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), ApproveGas: 21000, CreateGas: 50000, NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	funding := &lifecycleFunding{bzz: big.NewInt(1000), native: big.NewInt(1_000_000)}
	worker, err := NewLifecycleWorker(store, exec, quotes, funding, LifecycleWorkerConfig{Lease: time.Minute, Interval: time.Hour})
	if err != nil {
		t.Fatalf("reconstruct lifecycle worker: %v", err)
	}
	service.ChainExecutor, service.Quotes, service.Funding = exec, quotes, funding
	return store, service, txs, network, worker
}

func service2CreateTask410Registry(t *testing.T, service *Service) Registry {
	t.Helper()
	owner, err := service.Store.FindUserByEmail(context.Background(), "lifecycle@example.com")
	if err != nil {
		t.Fatal(err)
	}
	created, err := service.CreateRegistryWithQuote(context.Background(), owner.ID, "restart-reverted", "restart-reverted.eth", false, RegistryQuoteInputs{SizeBytes: 1 << 20, DurationDays: 30, Redundancy: "medium"})
	if err != nil {
		t.Fatalf("create reverted registry: %v", err)
	}
	return created.Registry
}

func authSubjectResolverForTask410(service *Service) auth.SubjectResolver {
	return auth.SubjectResolver{Tokens: service.Tokens}
}

func chainReceiptPendingForTask410() chainpkg.ReceiptStatus  { return chainpkg.ReceiptPending }
func chainReceiptSuccessForTask410() chainpkg.ReceiptStatus  { return chainpkg.ReceiptSuccess }
func chainReceiptRevertedForTask410() chainpkg.ReceiptStatus { return chainpkg.ReceiptReverted }

func TestTask410PublicationRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "publication.sqlite")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	master := newTestFeedKeyCipher(t)
	batch := testBatchID("task410-publication-batch")
	service := &Service{Store: store, Tokens: newTestSessionManager(t), RegistryDomain: "task410.test", FeedKeys: master}
	initialFeeds := &MemoryRegistryFeedStore{Feeds: map[string]string{}}
	service.Publisher = &Publisher{Documents: &memoryUploader{refs: map[string][]byte{}}, Feeds: initialFeeds, FeedsReader: initialFeeds}
	owner, _, err := service.RegisterUser(ctx, "task410-publication@example.test", "password123")
	if err != nil {
		t.Fatal(err)
	}
	batchHex := hex.EncodeToString(batch[:])
	created := seedPublishingRegistry(t, store, service, owner.ID, "task410-publication", "task410-publication.eth", true, batchHex)
	reg := created.Registry
	bee := beeharness.New(beeharness.Options{BatchID: batch, BatchOwner: common.HexToAddress(reg.FeedOwnerAddress)})
	defer bee.Close()
	beeClient := &http.Client{Transport: localHandlerTransport{handler: bee.Handler()}}
	gateways := chunkstore.NewGateways([]*chunkstore.Gateway{chunkstore.NewGateway("http://bee.local", beeClient)}, chunkstore.DefaultConfig())
	reader := &docstore.FeedReader{Store: gateways, LookupTimeout: time.Second}
	stamps := stamper.NewService(store.DB, stamper.Options{Keys: &FeedKeySource{Service: service}})
	objects := NewChunkObjectStore(store, gateways, stamps)
	updater := &ChunkRegistryFeedUpdater{Keys: service, Store: store, Chunks: gateways, Stamps: stamps, Reader: reader}
	bootstrap := &BootstrapFeedUpdater{Inner: updater, Store: store}
	service.Publisher = &Publisher{Documents: objects, Feeds: bootstrap, FeedsReader: reader}
	reconciler, err := NewReconciler(store, objects, bootstrap, reader)
	if err != nil {
		t.Fatal(err)
	}
	reconciler.BackoffBase, reconciler.BackoffMax = 0, 0
	bee.SetFault(beeharness.Fault{Method: http.MethodPost, PathPrefix: "/chunks", Status: http.StatusServiceUnavailable})
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if !beeSawFailure(bee, http.MethodPost, "/chunks") {
		t.Logf("bee requests after chunks fault: %+v", bee.Requests())
		t.Fatal("publication did not hit injected /chunks fault")
	}
	bee.ClearFault()
	bee.SetFault(beeharness.Fault{Method: http.MethodPost, PathPrefix: "/soc", Status: http.StatusServiceUnavailable})
	for i := 0; i < 5; i++ {
		if err := reconciler.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !beeSawFailure(bee, http.MethodPost, "/soc/") {
		t.Fatal("publication did not hit injected /soc fault")
	}
	jobsBefore, err := store.listJobsForRegistry(ctx, reg.ID)
	if err != nil || len(jobsBefore) != 3 {
		t.Fatalf("publication jobs before restart=%d err=%v", len(jobsBefore), err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store2, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	service2 := &Service{Store: store2, Tokens: newTestSessionManager(t), RegistryDomain: "task410.test", FeedKeys: newTestFeedKeyCipher(t)}
	stamps2 := stamper.NewService(store2.DB, stamper.Options{Keys: &FeedKeySource{Service: service2}})
	reader2 := &docstore.FeedReader{Store: gateways, LookupTimeout: time.Second}
	objects2 := NewChunkObjectStore(store2, gateways, stamps2)
	updater2 := &ChunkRegistryFeedUpdater{Keys: service2, Store: store2, Chunks: gateways, Stamps: stamps2, Reader: reader2}
	bootstrap2 := &BootstrapFeedUpdater{Inner: updater2, Store: store2}
	service2.Publisher = &Publisher{Documents: objects2, Feeds: bootstrap2, FeedsReader: reader2}
	public2 := NewHTTPServer(service2, auth.SubjectResolver{Tokens: service2.Tokens})
	feedSigner := &FeedSigner{Store: store2, Feeds: updater2, ResolveFeeds: reader2, Docs: &docstore.Files{Getter: gateways}, Bytes: objects2}
	internal2, err := NewInternalFeedServer(feedSigner, &PublicationBinder{Store: store2}, []byte(testInternalSecret), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = public2
	internalClient := &http.Client{Transport: localHandlerTransport{handler: internal2}}
	_ = internalClient
	reconciler2, err := NewReconciler(store2, objects2, bootstrap2, reader2)
	if err != nil {
		t.Fatal(err)
	}
	reconciler2.BackoffBase, reconciler2.BackoffMax = 0, 0
	bee.ClearFault()
	for i := 0; i < 12; i++ {
		if err := reconciler2.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	final, err := store2.FindRegistryByID(ctx, reg.ID)
	if err != nil || final.ProvisioningState != ProvisioningStateReady {
		t.Fatalf("publication restart state=%q err=%v", final.ProvisioningState, err)
	}
	jobsAfter, err := store2.listJobsForRegistry(ctx, reg.ID)
	if err != nil || len(jobsAfter) != 3 {
		t.Fatalf("publication jobs after restart=%d err=%v", len(jobsAfter), err)
	}
	for _, job := range jobsAfter {
		if job.State != PublicationStateSucceeded || job.ObjectRef == "" || job.FeedRef == "" {
			t.Fatalf("publication job did not converge: %+v", job)
		}
		content, err := objects2.Get(ctx, job.ObjectRef)
		if err != nil || len(content) == 0 {
			t.Fatalf("published object %q unreadable after restart: %v", job.ObjectRef, err)
		}
	}
	socSuccesses := 0
	for _, req := range bee.Requests() {
		if req.Method == http.MethodPost && canonicalSOCPath(req.Path) && req.Status == http.StatusCreated {
			socSuccesses++
		}
	}
	if socSuccesses != 3 {
		t.Fatalf("feed advancement count=%d, want exactly 3", socSuccesses)
	}
}
