package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"

	"github.com/uncloud-registry/registry/internal/controlplane/chain"
)

const testExecutorChainID uint64 = 11155111

var (
	testPostageContract = common.HexToAddress("0x1111111111111111111111111111111111111111")
	testBZZToken        = common.HexToAddress("0x2222222222222222222222222222222222222222")
)

type fakePostageTransactions struct {
	mu     sync.Mutex
	signer PostageTransactions

	approveBuild func(ApproveRequest) (SignedTransaction, error)
	createBuild  func(CreateBatchRequest) (SignedTransaction, error)
	topUpBuild   func(TopUpRequest) (SignedTransaction, error)

	approveCalls int
	createCalls  int
	topUpCalls   int
	approveErr   error
	createErr    error
	topUpErr     error

	lastKey       []byte
	keySnapshots  [][]byte
	approveNonces []uint64
	createNonces  []uint64
	topUpNonces   []uint64
	approveReqs   []ApproveRequest
	createReqs    []CreateBatchRequest
	topUpReqs     []TopUpRequest
}

func (f *fakePostageTransactions) recordKey(key []byte) {
	f.lastKey = key
	cp := append([]byte(nil), key...)
	f.keySnapshots = append(f.keySnapshots, cp)
}

func (f *fakePostageTransactions) Approve(req ApproveRequest) (SignedTransaction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.approveCalls++
	f.approveNonces = append(f.approveNonces, req.Nonce)
	f.approveReqs = append(f.approveReqs, req)
	f.recordKey(req.PrivateKey)
	if f.approveErr != nil {
		return SignedTransaction{}, f.approveErr
	}
	if f.approveBuild != nil {
		return f.approveBuild(req)
	}
	return f.signer.Approve(req)
}

func (f *fakePostageTransactions) CreateBatch(req CreateBatchRequest) (SignedTransaction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	f.createNonces = append(f.createNonces, req.Nonce)
	f.createReqs = append(f.createReqs, req)
	f.recordKey(req.PrivateKey)
	if f.createErr != nil {
		return SignedTransaction{}, f.createErr
	}
	if f.createBuild != nil {
		return f.createBuild(req)
	}
	return f.signer.CreateBatch(req)
}

func (f *fakePostageTransactions) TopUp(req TopUpRequest) (SignedTransaction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topUpCalls++
	f.topUpNonces = append(f.topUpNonces, req.Nonce)
	f.topUpReqs = append(f.topUpReqs, req)
	f.recordKey(req.PrivateKey)
	if f.topUpErr != nil {
		return SignedTransaction{}, f.topUpErr
	}
	if f.topUpBuild != nil {
		return f.topUpBuild(req)
	}
	return f.signer.TopUp(req)
}

type fakeTransactionNetwork struct {
	mu            sync.Mutex
	estimateCalls int
	estimateFrom  common.Address
	estimateTo    common.Address
	estimateData  []byte
	estimateValue uint64
	estimateErr   error

	broadcastCalls int
	broadcastRaws  [][]byte
	broadcastErrs  []error
	broadcastHook  func(int)

	transactionKnown bool
	transactionErr   error
	transactionCalls int

	receiptCalls         int
	receiptHook          func(int)
	receiptErr           error
	receiptStatus        chain.ReceiptStatus
	receiptStatusForCall func(int) chain.ReceiptStatus
	receiptBlock         uint64
	receiptLogs          []types.Log
	receiptHash          *common.Hash
}

func (f *fakeTransactionNetwork) EstimateGas(_ context.Context, from, to common.Address, data []byte) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.estimateCalls++
	f.estimateFrom, f.estimateTo = from, to
	f.estimateData = append([]byte(nil), data...)
	if f.estimateErr != nil {
		return 0, f.estimateErr
	}
	if f.estimateValue != 0 {
		return f.estimateValue, nil
	}
	return 18_000, nil
}

func (f *fakeTransactionNetwork) Broadcast(_ context.Context, raw []byte) error {
	f.mu.Lock()
	f.broadcastCalls++
	call := f.broadcastCalls
	f.broadcastRaws = append(f.broadcastRaws, append([]byte(nil), raw...))
	var err error
	if len(f.broadcastErrs) > 0 {
		err = f.broadcastErrs[0]
		f.broadcastErrs = f.broadcastErrs[1:]
	}
	hook := f.broadcastHook
	f.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	return err
}

func (f *fakeTransactionNetwork) TransactionByHash(_ context.Context, _ common.Hash) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.transactionCalls++
	if f.transactionErr != nil {
		return false, f.transactionErr
	}
	return f.transactionKnown, nil
}

func (f *fakeTransactionNetwork) Receipt(_ context.Context, hash common.Hash) (ReceiptState, error) {
	f.mu.Lock()
	f.receiptCalls++
	call := f.receiptCalls
	if f.receiptErr != nil {
		err := f.receiptErr
		f.mu.Unlock()
		return ReceiptState{}, err
	}
	if f.receiptHash != nil {
		hash = *f.receiptHash
	}
	logs := append([]types.Log(nil), f.receiptLogs...)
	for i := range logs {
		if logs[i].TxHash == (common.Hash{}) {
			logs[i].TxHash = hash
		}
		if logs[i].BlockNumber == 0 {
			logs[i].BlockNumber = f.receiptBlock
		}
	}
	hook := f.receiptHook
	status := f.receiptStatus
	if f.receiptStatusForCall != nil {
		status = f.receiptStatusForCall(call)
	}
	state := ReceiptState{
		Status:      status,
		TxHash:      hash,
		BlockNumber: f.receiptBlock,
		Logs:        logs,
	}
	f.mu.Unlock()
	if hook != nil {
		hook(call)
	}
	return state, nil
}

type fakeBatchCreatedDecoder struct {
	mu       sync.Mutex
	calls    int
	expected chain.BatchCreatedExpectation
	logs     []types.Log
	err      error
	created  chain.BatchCreated
}

func (f *fakeBatchCreatedDecoder) DecodeBatchCreated(logs []types.Log, expected chain.BatchCreatedExpectation) (chain.BatchCreated, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.expected = expected
	f.logs = append([]types.Log(nil), logs...)
	if f.err != nil {
		return chain.BatchCreated{}, f.err
	}
	return f.created, nil
}

type chainExecutorHarness struct {
	store   *Store
	service *Service
	txs     *fakePostageTransactions
	network *fakeTransactionNetwork
	decoder *fakeBatchCreatedDecoder
	exec    *ChainExecutor
	reg     Registry
	key     []byte
}

func newChainExecutorHarness(t *testing.T) *chainExecutorHarness {
	t.Helper()
	ctx := context.Background()
	store := newChainOperationTestStore(t)

	key := bytes.Repeat([]byte{0x21}, 32)
	priv, err := ethcrypto.ToECDSA(key)
	if err != nil {
		t.Fatalf("derive test key: %v", err)
	}
	ownerAddress := strings.ToLower(ethcrypto.PubkeyToAddress(priv.PublicKey).Hex())

	owner, err := store.CreateUser(ctx, "executor-owner@example.test", "hash")
	if err != nil {
		t.Fatalf("create owner: %v", err)
	}
	cipher := newTestFeedKeyCipher(t)
	reg, err := store.CreateRegistry(ctx, Registry{
		Slug:             "executor",
		Host:             "executor.example.test",
		ENSName:          "executor.eth",
		OwnerUserID:      owner.ID,
		FeedOwnerAddress: ownerAddress,
	}, cipher, key)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}

	service := &Service{Store: store, FeedKeys: cipher}
	signer, err := NewPostageTransactions(ChainTransactionConfig{
		ChainID:         new(big.Int).SetUint64(testExecutorChainID),
		BZZToken:        testBZZToken,
		PostageContract: testPostageContract,
	})
	if err != nil {
		t.Fatalf("new postage transactions: %v", err)
	}
	txs := &fakePostageTransactions{signer: signer}
	network := &fakeTransactionNetwork{transactionKnown: true, receiptStatus: chain.ReceiptSuccess, receiptBlock: 11}
	decoder := &fakeBatchCreatedDecoder{}
	exec, err := NewChainExecutor(store, service, txs, network, ChainExecutorConfig{
		ChainID:         testExecutorChainID,
		BZZToken:        testBZZToken,
		PostageContract: testPostageContract,
		BatchCreated:    decoder,
		GasMarginBPS:    1000,
	})
	if err != nil {
		t.Fatalf("new chain executor: %v", err)
	}

	return &chainExecutorHarness{
		store:   store,
		service: service,
		txs:     txs,
		network: network,
		decoder: decoder,
		exec:    exec,
		reg:     reg,
		key:     key,
	}
}

func (h *chainExecutorHarness) activeOperation(t *testing.T, regID int64) ChainOperation {
	t.Helper()
	op, found, err := h.store.ActiveChainOperation(context.Background(), regID)
	if err != nil {
		t.Fatalf("find active operation: %v", err)
	}
	if !found {
		t.Fatal("expected an active chain operation")
	}
	return op
}

func assertKeyWiped(t *testing.T, key []byte) {
	t.Helper()
	for i, b := range key {
		if b != 0 {
			t.Fatalf("transient key byte %d was not wiped: %x", i, key)
		}
	}
}

func TestChainExecutorSignsAndBroadcastsInsideKeyBoundary(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(7), GasLimit: 21000}
	op, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, req)
	if err != nil {
		t.Fatalf("execute approve: %v", err)
	}
	if op.Status != ChainOperationStatusConfirmed || op.Nonce == nil || *op.Nonce != 0 {
		t.Fatalf("unexpected confirmed operation: %+v", op)
	}
	if h.txs.approveCalls != 1 || len(h.txs.approveNonces) != 1 || h.txs.approveNonces[0] != 0 {
		t.Fatalf("unexpected signer calls/nonces: %+v", h.txs.approveNonces)
	}
	if len(h.txs.keySnapshots) != 1 || !bytes.Equal(h.txs.keySnapshots[0], h.key) {
		t.Fatalf("signer did not receive the decrypted feed key inside the boundary")
	}
	assertKeyWiped(t, h.txs.lastKey)
	if h.network.broadcastCalls != 1 || h.network.receiptCalls != 1 {
		t.Fatalf("expected one broadcast and one receipt, got %d/%d", h.network.broadcastCalls, h.network.receiptCalls)
	}
	if !bytes.Equal(h.network.broadcastRaws[0], op.RawTransaction) {
		t.Fatal("broadcast did not use the exact signed raw bytes")
	}
	rowDump := fmt.Sprintf("%s|%s|%s", string(op.RawTransaction), derefString(op.TransactionHash), derefString(op.FailureReason))
	if strings.Contains(rowDump, string(h.key)) {
		t.Fatal("transient key material leaked into durable operation fields")
	}
}

func TestChainExecutorReservedBeforeSigningCrashWindow(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	h.txs.approveErr = errors.New("signer unavailable")

	if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); err == nil {
		t.Fatal("expected signing failure")
	}
	reserved := h.activeOperation(t, h.reg.ID)
	if reserved.Status != ChainOperationStatusReserved || reserved.Nonce != nil || reserved.RawTransaction != nil || reserved.TransactionHash != nil {
		t.Fatalf("crash before signing must leave a reserved row: %+v", reserved)
	}
	assertKeyWiped(t, h.txs.lastKey)

	h.txs.approveErr = nil
	op, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
	if err != nil {
		t.Fatalf("retry after reserved crash: %v", err)
	}
	if op.Status != ChainOperationStatusConfirmed {
		t.Fatalf("expected confirmation after retry, got %+v", op)
	}
	if h.txs.approveCalls != 2 || h.network.broadcastCalls != 1 {
		t.Fatalf("retry must sign once more and broadcast once: sign=%d broadcast=%d", h.txs.approveCalls, h.network.broadcastCalls)
	}
}

func TestChainExecutorSignedBeforeBroadcastCrashWindow(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	h.network.broadcastErrs = []error{errors.New("rpc unavailable")}

	if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); err == nil {
		t.Fatal("expected broadcast failure")
	}
	signed := h.activeOperation(t, h.reg.ID)
	if signed.Status != ChainOperationStatusSigned || signed.Nonce == nil || signed.TransactionHash == nil || len(signed.RawTransaction) == 0 {
		t.Fatalf("crash before broadcast must leave a signed row: %+v", signed)
	}
	firstRaw := append([]byte(nil), signed.RawTransaction...)
	firstHash := *signed.TransactionHash
	firstNonce := *signed.Nonce

	op, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
	if err != nil {
		t.Fatalf("retry after signed crash: %v", err)
	}
	if op.Status != ChainOperationStatusConfirmed {
		t.Fatalf("expected confirmation, got %+v", op)
	}
	if h.txs.approveCalls != 1 {
		t.Fatalf("a signed row must never be re-signed: calls=%d", h.txs.approveCalls)
	}
	if h.network.broadcastCalls != 2 {
		t.Fatalf("expected a rebroadcast and a successful broadcast, got %d", h.network.broadcastCalls)
	}
	if !bytes.Equal(h.network.broadcastRaws[0], firstRaw) || !bytes.Equal(h.network.broadcastRaws[1], firstRaw) {
		t.Fatal("retry must rebroadcast byte-identical raw transaction")
	}
	if op.TransactionHash == nil || *op.TransactionHash != firstHash || op.Nonce == nil || *op.Nonce != firstNonce {
		t.Fatal("retry must not change persisted hash or nonce")
	}
}

func TestChainExecutorTreatsKnownAndUnderpricedBroadcastsAsIdempotent(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"already known", ErrChainBroadcastKnown},
		{"replacement underpriced", ErrChainBroadcastUnderpriced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.broadcastErrs = []error{tc.err}
			op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
			if err != nil {
				t.Fatalf("idempotent broadcast outcome must not fail: %v", err)
			}
			if op.Status != ChainOperationStatusConfirmed {
				t.Fatalf("expected confirmation, got %+v", op)
			}
			if h.network.receiptCalls != 1 {
				t.Fatalf("idempotent outcome must still check the receipt: %d", h.network.receiptCalls)
			}
		})
	}
}

func TestChainExecutorBroadcastBeforeReceiptCrashWindow(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	h.network.receiptErr = chain.ErrReceiptTimeout

	if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); err == nil {
		t.Fatal("expected pending receipt failure")
	}
	broadcast := h.activeOperation(t, h.reg.ID)
	if broadcast.Status != ChainOperationStatusBroadcast || broadcast.ReceiptStatus != nil {
		t.Fatalf("crash before receipt must leave a broadcast row: %+v", broadcast)
	}
	firstRaw := append([]byte(nil), broadcast.RawTransaction...)

	h.network.receiptErr = nil
	op, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
	if err != nil {
		t.Fatalf("retry after broadcast crash: %v", err)
	}
	if op.Status != ChainOperationStatusConfirmed {
		t.Fatalf("expected confirmation, got %+v", op)
	}
	if h.txs.approveCalls != 1 {
		t.Fatalf("broadcast retry must not re-sign: calls=%d", h.txs.approveCalls)
	}
	if h.network.broadcastCalls != 1 {
		t.Fatalf("retry must reconcile without rebroadcasting, got %d broadcasts", h.network.broadcastCalls)
	}
	if !bytes.Equal(h.network.broadcastRaws[0], firstRaw) {
		t.Fatal("initial broadcast must use the persisted raw transaction")
	}
}

func TestChainExecutorReceiptBeforeCompletionCrashWindow(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()

	op, err := h.store.ReserveChainOperation(ctx, h.reg.ID, ChainOperationKindTopUp, ChainOperationStepTopUp)
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	topUp, err := h.txs.signer.TopUp(TopUpRequest{BatchID: [32]byte{1}, AmountPerChunk: bigFromInt(9), Nonce: 0, PrivateKey: h.key})
	if err != nil {
		t.Fatalf("sign topup fixture: %v", err)
	}
	if _, err := h.store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
		if nonce != topUp.Nonce {
			t.Fatalf("fixture nonce = %d, allocated %d", topUp.Nonce, nonce)
		}
		return topUp.Raw, topUp.Hash.Hex(), nil
	}); err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, err := h.store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
		t.Fatalf("mark broadcast: %v", err)
	}
	stored, err := h.store.GetChainOperation(ctx, op.ID)
	if err != nil {
		t.Fatalf("get broadcast: %v", err)
	}

	receipt, err := h.exec.fetchReceipt(ctx, common.HexToHash(*stored.TransactionHash))
	if err != nil {
		t.Fatalf("observe receipt: %v", err)
	}
	if receipt.Status != chain.ReceiptSuccess || receipt.BlockNumber != 11 {
		t.Fatalf("unexpected observed receipt: %+v", receipt)
	}
	afterObserve, err := h.store.GetChainOperation(ctx, op.ID)
	if err != nil {
		t.Fatalf("get after receipt: %v", err)
	}
	if afterObserve.Status != ChainOperationStatusBroadcast || afterObserve.ReceiptStatus != nil {
		t.Fatalf("a crash after observing a receipt must leave the row broadcast: %+v", afterObserve)
	}

	completed, err := h.exec.ExecuteTopUp(ctx, h.reg.ID, TopUpRequest{BatchID: [32]byte{1}, AmountPerChunk: bigFromInt(9)})
	if err != nil {
		t.Fatalf("retry after receipt crash: %v", err)
	}
	if completed.Status != ChainOperationStatusConfirmed || completed.ReceiptBlockNumber == nil || *completed.ReceiptBlockNumber != 11 {
		t.Fatalf("expected confirmation from re-observed receipt, got %+v", completed)
	}
	if h.txs.topUpCalls != 0 {
		t.Fatalf("an already-broadcast operation must never be signed: %d", h.txs.topUpCalls)
	}
}

func TestChainExecutorCompletionReplayIsIdempotent(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()
	req := CreateBatchRequest{Owner: common.HexToAddress("0x2222222222222222222222222222222222222222"), InitialBalance: bigFromInt(100), Depth: 20, BucketDepth: 16}
	h.decoder.created = chain.BatchCreated{BatchID: [32]byte{0xcd}, Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}
	h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
	first, batch, err := h.exec.ExecuteCreateBatch(ctx, h.reg.ID, req)
	if err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if first.Status != ChainOperationStatusConfirmed || batch == nil {
		t.Fatalf("unexpected first result: %+v batch=%+v", first, batch)
	}
	broadcasts := h.network.broadcastCalls
	receipts := h.network.receiptCalls
	signs := h.txs.createCalls

	replay, replayBatch, err := h.exec.ExecuteCreateBatch(ctx, h.reg.ID, req)
	if err != nil {
		t.Fatalf("completion replay: %v", err)
	}
	if replay.ID != first.ID || replay.Status != ChainOperationStatusConfirmed {
		t.Fatalf("completion replay must return the same terminal row: %+v", replay)
	}
	if replayBatch == nil || replayBatch.BatchID != batch.BatchID {
		t.Fatalf("completion replay must return the durable batch ID: first=%+v replay=%+v", batch, replayBatch)
	}
	if h.network.broadcastCalls != broadcasts || h.network.receiptCalls != receipts || h.txs.createCalls != signs {
		t.Fatal("completion replay must perform no further signatures, broadcasts, or receipt reads")
	}
}

func TestChainExecutorReceiptAgreement(t *testing.T) {
	t.Run("transaction hash mismatch", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		other := common.HexToHash("0xdead")
		h.network.receiptHash = &other
		if _, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); !errors.Is(err, ErrChainReceiptMismatch) {
			t.Fatalf("expected receipt mismatch, got %v", err)
		}
		op := h.activeOperation(t, h.reg.ID)
		if op.Status != ChainOperationStatusBroadcast {
			t.Fatalf("mismatched receipt must stay retryable, got %+v", op)
		}
	})

	t.Run("reverted receipt is terminal", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		h.network.receiptStatus = chain.ReceiptReverted
		if _, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); !errors.Is(err, ErrChainTransactionReverted) {
			t.Fatalf("expected reverted error, got %v", err)
		}
		rows, err := h.store.ListChainOperationsForRegistry(context.Background(), h.reg.ID)
		if err != nil || len(rows) != 1 {
			t.Fatalf("list terminal operation: %v rows=%d", err, len(rows))
		}
		op := rows[0]
		if op.Status != ChainOperationStatusFailed || op.Retryable || op.FailureReason == nil {
			t.Fatalf("revert must be a terminal bounded failure: %+v", op)
		}
		if strings.Contains(*op.FailureReason, "0x") || len(*op.FailureReason) > 64 {
			t.Fatalf("revert reason must be bounded and data-free: %q", *op.FailureReason)
		}
	})

	t.Run("pending receipt stays retryable", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		h.network.receiptStatus = chain.ReceiptPending
		if _, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}); !errors.Is(err, ErrChainTransactionPending) {
			t.Fatalf("expected pending error, got %v", err)
		}
		op := h.activeOperation(t, h.reg.ID)
		if op.Status != ChainOperationStatusBroadcast {
			t.Fatalf("pending receipt must remain retryable, got %+v", op)
		}
	})

	t.Run("create requires exact BatchCreated agreement", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		req := CreateBatchRequest{
			Owner:          common.HexToAddress("0x3333333333333333333333333333333333333333"),
			InitialBalance: bigFromInt(500),
			Depth:          21,
			BucketDepth:    chain.BucketDepth,
			BatchNonce:     [32]byte{0xaa},
			Immutable:      true,
		}
		created := chain.BatchCreated{BatchID: [32]byte{0xbb}, Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}
		h.decoder.created = created
		h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
		op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
		if err != nil {
			t.Fatalf("create batch: %v", err)
		}
		if op.Status != ChainOperationStatusConfirmed || batch == nil || batch.BatchID != created.BatchID {
			t.Fatalf("unexpected create result: %+v batch=%+v", op, batch)
		}
		if h.decoder.calls != 1 {
			t.Fatalf("expected exactly one event decode, got %d", h.decoder.calls)
		}
		want := chain.BatchCreatedExpectation{Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}
		if h.decoder.expected != want {
			t.Fatalf("event expectation = %+v, want %+v", h.decoder.expected, want)
		}
		if len(h.decoder.logs) != 1 || h.decoder.logs[0].Address != testPostageContract {
			t.Fatalf("receipt logs were not passed to exact contract/event verification: %+v", h.decoder.logs)
		}
	})

	t.Run("create event mismatch stays retryable", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		h.decoder.err = chain.ErrBatchCreatedMismatch
		h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
		if _, _, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, CreateBatchRequest{Owner: common.HexToAddress("0x44"), InitialBalance: bigFromInt(1), Depth: 21, BucketDepth: 16}); !errors.Is(err, chain.ErrBatchCreatedMismatch) {
			t.Fatalf("expected event mismatch, got %v", err)
		}
		op := h.activeOperation(t, h.reg.ID)
		if op.Status != ChainOperationStatusBroadcast {
			t.Fatalf("event mismatch must stay retryable, got %+v", op)
		}
	})
}

func TestChainExecutorConcurrentBuyAndTopUp(t *testing.T) {
	h := newChainExecutorHarness(t)
	ctx := context.Background()

	type result struct {
		kind string
		err  error
	}
	results := make(chan result, 2)
	go func() {
		_, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
		results <- result{kind: ChainOperationKindBuy, err: err}
	}()
	go func() {
		_, err := h.exec.ExecuteTopUp(ctx, h.reg.ID, TopUpRequest{BatchID: [32]byte{2}, AmountPerChunk: bigFromInt(3)})
		results <- result{kind: ChainOperationKindTopUp, err: err}
	}()

	var successes int
	var active int
	winner := ""
	for i := 0; i < 2; i++ {
		res := <-results
		switch {
		case res.err == nil:
			successes++
			winner = res.kind
		case errors.Is(res.err, ErrChainOperationActive):
			active++
		default:
			t.Fatalf("unexpected concurrent executor error: %v", res.err)
		}
	}
	if successes != 1 || active != 1 {
		t.Fatalf("successes=%d active-refusals=%d, want 1/1", successes, active)
	}
	rows, err := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
	if err != nil {
		t.Fatalf("list operations: %v", err)
	}
	if len(rows) != 1 || rows[0].Kind != winner || rows[0].Status != ChainOperationStatusConfirmed {
		t.Fatalf("expected exactly one confirmed winning operation, got %+v", rows)
	}
}

func TestNewPostageTransactionsSignsCanonicalTransactions(t *testing.T) {
	key := bytes.Repeat([]byte{0x37}, 32)
	priv, err := ethcrypto.ToECDSA(key)
	if err != nil {
		t.Fatalf("derive key: %v", err)
	}
	bzz := common.HexToAddress("0x5555555555555555555555555555555555555555")
	postage := common.HexToAddress("0x6666666666666666666666666666666666666666")
	chainID := big.NewInt(4242)
	txs, err := NewPostageTransactions(ChainTransactionConfig{ChainID: chainID, BZZToken: bzz, PostageContract: postage})
	if err != nil {
		t.Fatalf("new postage transactions: %v", err)
	}

	amount := bigFromInt(1234)
	signed, err := txs.Approve(ApproveRequest{Spender: postage, Amount: amount, GasLimit: 50000, Nonce: 3, PrivateKey: key})
	if err != nil {
		t.Fatalf("sign approve: %v", err)
	}
	if signed.Nonce != 3 || signed.Hash == (common.Hash{}) {
		t.Fatalf("unexpected signed approve: %+v", signed)
	}
	var tx types.Transaction
	if err := tx.UnmarshalBinary(signed.Raw); err != nil {
		t.Fatalf("decode signed approve: %v", err)
	}
	if tx.Nonce() != 3 || tx.To() == nil || *tx.To() != bzz || tx.ChainId().Cmp(chainID) != 0 {
		t.Fatalf("unexpected approve transaction: nonce=%d to=%v chain=%v", tx.Nonce(), tx.To(), tx.ChainId())
	}
	wantData, err := chain.EncodeApprove(postage, amount)
	if err != nil {
		t.Fatalf("encode expected approve: %v", err)
	}
	if !bytes.Equal(tx.Data(), wantData) {
		t.Fatalf("approve data = %x, want %x", tx.Data(), wantData)
	}
	sender, err := types.Sender(types.LatestSignerForChainID(chainID), &tx)
	if err != nil {
		t.Fatalf("recover sender: %v", err)
	}
	if sender != ethcrypto.PubkeyToAddress(priv.PublicKey) {
		t.Fatalf("sender = %v, want registry key address", sender)
	}

	created, err := txs.CreateBatch(CreateBatchRequest{
		Owner:          sender,
		InitialBalance: bigFromInt(99),
		Depth:          20,
		BucketDepth:    chain.BucketDepth,
		BatchNonce:     [32]byte{9},
		Immutable:      true,
		GasLimit:       100000,
		Nonce:          4,
		PrivateKey:     key,
	})
	if err != nil {
		t.Fatalf("sign createBatch: %v", err)
	}
	if len(created.Raw) == 0 {
		t.Fatal("expected raw createBatch transaction")
	}
	if _, err := txs.CreateBatch(CreateBatchRequest{Owner: sender, InitialBalance: bigFromInt(1), Depth: 20, BucketDepth: 15, PrivateKey: key}); err == nil {
		t.Fatal("non-16 bucket depth must be rejected")
	}
}

func bigFromInt(v int64) *big.Int {
	return new(big.Int).SetInt64(v)
}

func derefString(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

type broadcastRPC struct {
	mu       sync.Mutex
	chainID  uint64
	sendErr  string
	hash     *common.Hash
	rawSent  []byte
	sendCall int
}

func (s *broadcastRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID     json.RawMessage   `json:"id"`
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	writeResult := func(result any) {
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	}
	if req.Method == "eth_chainId" {
		writeResult(fmt.Sprintf("0x%x", s.chainID))
		return
	}
	if req.Method != "eth_sendRawTransaction" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.sendCall++
	if len(req.Params) == 1 {
		var rawHex string
		_ = json.Unmarshal(req.Params[0], &rawHex)
		s.rawSent, _ = hexutil.Decode(rawHex)
	}
	sendErr, hash := s.sendErr, s.hash
	s.mu.Unlock()
	if sendErr != "" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": req.ID,
			"error": map[string]any{"code": -32000, "message": sendErr},
		})
		return
	}
	if hash != nil {
		writeResult(hash.Hex())
		return
	}
	writeResult(common.Hash{}.Hex())
}

func TestProductionBroadcastClassification(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	chainID := big.NewInt(11155111)
	bzz := common.HexToAddress("0x2222222222222222222222222222222222222222")

	sign := func(to common.Address, value *big.Int, cid *big.Int) ([]byte, common.Hash) {
		t.Helper()
		tx := types.NewTx(&types.DynamicFeeTx{
			ChainID:   cid,
			Nonce:     7,
			GasTipCap: big.NewInt(1),
			GasFeeCap: big.NewInt(2),
			Gas:       21000,
			To:        &to,
			Value:     value,
		})
		signed, err := types.SignTx(tx, types.LatestSignerForChainID(cid), key)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		raw, err := signed.MarshalBinary()
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		return raw, signed.Hash()
	}

	raw, hash := sign(testPostageContract, new(big.Int), chainID)

	newClient := func(t *testing.T, rpc *broadcastRPC) *chain.Client {
		t.Helper()
		ts := httptest.NewServer(rpc)
		t.Cleanup(ts.Close)
		rpcURL, _ := url.Parse(ts.URL)
		explorerURL, _ := url.Parse("https://explorer.example.test")
		client, err := chain.NewClient(chain.Config{
			ChainID:         chainID.Uint64(),
			Name:            "test",
			RPCURL:          rpcURL,
			BZZToken:        bzz,
			PostageContract: testPostageContract,
			ExplorerURL:     explorerURL,
			NativeSymbol:    "ETH",
			BlockTime:       time.Second,
			QuoteTTL:        time.Minute,
			GasMarginBPS:    100,
			ReceiptTimeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("new client: %v", err)
		}
		return client
	}

	for _, tc := range []struct {
		name    string
		sendErr string
		hash    *common.Hash
		want    error
	}{
		{name: "success", hash: &hash},
		{name: "already known", sendErr: "already known", want: chain.ErrTransactionAlreadyKnown},
		{name: "underpriced", sendErr: "replacement transaction underpriced", want: chain.ErrTransactionReplacementUnderpriced},
		{name: "nonce too low (geth)", sendErr: "nonce too low", want: chain.ErrTransactionNonceTooLow},
		{name: "nonce too low (hardhat)", sendErr: "Nonce too low. Expected nonce to be 1 but got 0. Note that transactions can't be queued when automining.", want: chain.ErrTransactionNonceTooLow},
		{name: "other error", sendErr: "execution reverted", want: chain.ErrRPCError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &broadcastRPC{chainID: chainID.Uint64(), sendErr: tc.sendErr, hash: tc.hash}
			client := newClient(t, rpc)
			err = client.Broadcast(context.Background(), raw)
			if !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
			if rpc.sendCall != 1 {
				t.Fatalf("want one send, got %d", rpc.sendCall)
			}
			if !bytes.Equal(rpc.rawSent, raw) {
				t.Fatal("broadcast must send the exact persisted bytes")
			}
		})
	}

	t.Run("wrong chain id is rejected before send", func(t *testing.T) {
		wrongRaw, _ := sign(testPostageContract, new(big.Int), big.NewInt(1))
		rpc := &broadcastRPC{chainID: chainID.Uint64(), hash: &hash}
		client := newClient(t, rpc)
		if err := client.Broadcast(context.Background(), wrongRaw); !errors.Is(err, chain.ErrRPCBadResponse) {
			t.Fatalf("want bad response, got %v", err)
		}
		if rpc.sendCall != 0 {
			t.Fatal("invalid transaction must not be sent")
		}
	})

	t.Run("wrong recipient and value are rejected before send", func(t *testing.T) {
		for _, raw := range [][]byte{
			func() []byte {
				raw, _ := sign(common.HexToAddress("0x3333333333333333333333333333333333333333"), new(big.Int), chainID)
				return raw
			}(),
			func() []byte { raw, _ := sign(testPostageContract, big.NewInt(1), chainID); return raw }(),
		} {
			rpc := &broadcastRPC{chainID: chainID.Uint64(), hash: &hash}
			client := newClient(t, rpc)
			if err := client.Broadcast(context.Background(), raw); !errors.Is(err, chain.ErrRPCBadResponse) {
				t.Fatalf("want bad response, got %v", err)
			}
			if rpc.sendCall != 0 {
				t.Fatal("invalid transaction must not be sent")
			}
		}
	})

	t.Run("mismatched returned hash is rejected", func(t *testing.T) {
		other := common.HexToHash("0xdead")
		rpc := &broadcastRPC{chainID: chainID.Uint64(), hash: &other}
		client := newClient(t, rpc)
		if err := client.Broadcast(context.Background(), raw); !errors.Is(err, chain.ErrRPCBadResponse) {
			t.Fatalf("want bad response, got %v", err)
		}
	})
}

func signExecutorTransaction(t *testing.T, key []byte, chainID *big.Int, nonce uint64, to common.Address, value *big.Int, data []byte) SignedTransaction {
	t.Helper()
	priv, err := ethcrypto.ToECDSA(key)
	if err != nil {
		t.Fatalf("derive signing key: %v", err)
	}
	if value == nil {
		value = new(big.Int)
	}
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   chainID,
		Nonce:     nonce,
		GasTipCap: big.NewInt(1),
		GasFeeCap: big.NewInt(2),
		Gas:       100000,
		To:        &to,
		Value:     value,
		Data:      data,
	})
	signed, err := types.SignTx(tx, types.LatestSignerForChainID(chainID), priv)
	if err != nil {
		t.Fatalf("sign transaction: %v", err)
	}
	raw, err := signed.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal transaction: %v", err)
	}
	return SignedTransaction{
		Raw:   raw,
		Hash:  signed.Hash(),
		Nonce: signed.Nonce(),
		To:    to,
		Value: new(big.Int).Set(value),
	}
}

func mustEncodeApprove(t *testing.T, spender common.Address, amount *big.Int) []byte {
	t.Helper()
	data, err := chain.EncodeApprove(spender, amount)
	if err != nil {
		t.Fatalf("encode approve: %v", err)
	}
	return data
}

func mustEncodeCreate(t *testing.T, req CreateBatchRequest) []byte {
	t.Helper()
	data, err := chain.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
	if err != nil {
		t.Fatalf("encode create: %v", err)
	}
	return data
}

func TestChainExecutorRejectsMalformedSignerTransaction(t *testing.T) {
	chainID := new(big.Int).SetUint64(testExecutorChainID)
	req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(7), GasLimit: 100000}
	data := mustEncodeApprove(t, req.Spender, req.Amount)
	otherKey := bytes.Repeat([]byte{0x42}, 32)

	cases := []struct {
		name   string
		mutate func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction
	}{
		{
			name: "non-canonical raw",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				valid.Raw = append(append([]byte(nil), valid.Raw...), 0x00)
				return valid
			},
		},
		{
			name: "empty raw",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				valid.Raw = nil
				return valid
			},
		},
		{
			name: "wrong allocated nonce",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, h.key, chainID, 9, testBZZToken, new(big.Int), data)
			},
		},
		{
			name: "wrong chain id",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, h.key, big.NewInt(1), 0, testBZZToken, new(big.Int), data)
			},
		},
		{
			name: "wrong destination",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, h.key, chainID, 0, testPostageContract, new(big.Int), data)
			},
		},
		{
			name: "nonzero native value",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, h.key, chainID, 0, testBZZToken, big.NewInt(1), data)
			},
		},
		{
			name: "wrong signer",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, otherKey, chainID, 0, testBZZToken, new(big.Int), data)
			},
		},
		{
			name: "wrong calldata",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				return signExecutorTransaction(t, h.key, chainID, 0, testBZZToken, new(big.Int), mustEncodeApprove(t, req.Spender, bigFromInt(8)))
			},
		},
		{
			name: "reported hash mismatch",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				valid.Hash = common.HexToHash("0xdead")
				return valid
			},
		},
		{
			name: "reported nonce mismatch",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				valid.Nonce = 99
				return valid
			},
		},
		{
			name: "reported destination mismatch",
			mutate: func(t *testing.T, h *chainExecutorHarness, valid SignedTransaction) SignedTransaction {
				valid.To = testPostageContract
				return valid
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
				valid := signExecutorTransaction(t, h.key, chainID, 0, testBZZToken, new(big.Int), data)
				return tc.mutate(t, h, valid), nil
			}
			if _, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, req); !errors.Is(err, ErrChainTransactionInvalid) {
				t.Fatalf("want invalid transaction, got %v", err)
			}
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusReserved || op.RawTransaction != nil || op.TransactionHash != nil {
				t.Fatalf("malformed signer result must fail before persistence: %+v", op)
			}
			if h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
				t.Fatalf("malformed signer result must not broadcast or read receipts: %d/%d", h.network.broadcastCalls, h.network.receiptCalls)
			}
		})
	}
}

func TestChainExecutorRejectsMalformedPersistedTransaction(t *testing.T) {
	ctx := context.Background()
	chainID := new(big.Int).SetUint64(testExecutorChainID)
	t.Run("signed row signed by another key", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(3)}
		op, err := h.store.ReserveChainOperation(ctx, h.reg.ID, ChainOperationKindBuy, ChainOperationStepApprove)
		if err != nil {
			t.Fatalf("reserve: %v", err)
		}
		bad := signExecutorTransaction(t, bytes.Repeat([]byte{0x43}, 32), chainID, 0, testBZZToken, new(big.Int), mustEncodeApprove(t, req.Spender, req.Amount))
		if _, err := h.store.SignReservedChainOperation(ctx, op.ID, func(uint64) ([]byte, string, error) {
			return bad.Raw, bad.Hash.Hex(), nil
		}); err != nil {
			t.Fatalf("persist fixture: %v", err)
		}
		if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, req); !errors.Is(err, ErrChainTransactionInvalid) {
			t.Fatalf("want invalid transaction, got %v", err)
		}
		stored, err := h.store.GetChainOperation(ctx, op.ID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if stored.Status != ChainOperationStatusSigned {
			t.Fatalf("invalid persisted row must remain signed: %+v", stored)
		}
		if h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
			t.Fatalf("invalid persisted row must not broadcast or read receipts: %d/%d", h.network.broadcastCalls, h.network.receiptCalls)
		}
	})

	t.Run("broadcast row with malformed raw", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(4)}
		op, err := h.store.ReserveChainOperation(ctx, h.reg.ID, ChainOperationKindBuy, ChainOperationStepApprove)
		if err != nil {
			t.Fatalf("reserve: %v", err)
		}
		valid := signExecutorTransaction(t, h.key, chainID, 0, testBZZToken, new(big.Int), mustEncodeApprove(t, req.Spender, req.Amount))
		if _, err := h.store.SignReservedChainOperation(ctx, op.ID, func(uint64) ([]byte, string, error) {
			return valid.Raw, valid.Hash.Hex(), nil
		}); err != nil {
			t.Fatalf("persist fixture: %v", err)
		}
		if _, err := h.store.MarkChainOperationBroadcast(ctx, op.ID); err != nil {
			t.Fatalf("mark broadcast: %v", err)
		}
		if _, err := h.store.DB.ExecContext(ctx, `update chain_operations set raw_transaction = ? where id = ?`, append(append([]byte(nil), valid.Raw...), 0x00), op.ID); err != nil {
			t.Fatalf("tamper raw: %v", err)
		}
		if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, req); !errors.Is(err, ErrChainTransactionInvalid) {
			t.Fatalf("want invalid transaction, got %v", err)
		}
		if h.network.receiptCalls != 0 {
			t.Fatalf("invalid persisted row must not read a receipt: %d", h.network.receiptCalls)
		}
	})

	t.Run("terminal create request mismatch", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		req := CreateBatchRequest{Owner: common.HexToAddress("0x3333333333333333333333333333333333333333"), InitialBalance: bigFromInt(50), Depth: 20, BucketDepth: 16}
		h.decoder.created = chain.BatchCreated{BatchID: [32]byte{0xaa}, Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}
		h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
		if _, _, err := h.exec.ExecuteCreateBatch(ctx, h.reg.ID, req); err != nil {
			t.Fatalf("create fixture: %v", err)
		}
		signs, broadcasts, receipts := h.txs.createCalls, h.network.broadcastCalls, h.network.receiptCalls
		req.InitialBalance = bigFromInt(51)
		if _, _, err := h.exec.ExecuteCreateBatch(ctx, h.reg.ID, req); !errors.Is(err, ErrChainTransactionInvalid) {
			t.Fatalf("want request mismatch, got %v", err)
		}
		rows, err := h.store.ListChainOperationsForRegistry(ctx, h.reg.ID)
		if err != nil || len(rows) != 1 {
			t.Fatalf("mismatched replay must not allocate a row: %v rows=%d", err, len(rows))
		}
		if h.txs.createCalls != signs || h.network.broadcastCalls != broadcasts || h.network.receiptCalls != receipts {
			t.Fatal("mismatched terminal replay must have no side effects")
		}
	})

	t.Run("terminal approve request mismatch", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(5)}
		if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, req); err != nil {
			t.Fatalf("approve fixture: %v", err)
		}
		req.Amount = bigFromInt(6)
		if _, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, req); !errors.Is(err, ErrChainTransactionInvalid) {
			t.Fatalf("want request mismatch, got %v", err)
		}
	})
}

func TestChainExecutorRequiresBroadcastLookupProof(t *testing.T) {
	req := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}
	for _, tc := range []struct {
		name       string
		broadcast  error
		known      bool
		lookupErr  error
		want       error
		wantLookup int
	}{
		{name: "known identical", broadcast: ErrChainBroadcastKnown, known: true, wantLookup: 1},
		{name: "underpriced identical", broadcast: ErrChainBroadcastUnderpriced, known: true, wantLookup: 1},
		{name: "known absent", broadcast: ErrChainBroadcastKnown, known: false, want: ErrChainBroadcastUnconfirmed, wantLookup: 1},
		{name: "underpriced absent", broadcast: ErrChainBroadcastUnderpriced, known: false, want: ErrChainBroadcastUnconfirmed, wantLookup: 1},
		// A mined (even reverted) transaction is rebroadcast after a crash or
		// a node that reports the revert as a send error: the node answers
		// "nonce too low". The hash lookup decides whether it is ours.
		{name: "nonce too low identical", broadcast: chain.ErrTransactionNonceTooLow, known: true, wantLookup: 1},
		{name: "nonce too low absent", broadcast: chain.ErrTransactionNonceTooLow, known: false, want: ErrChainBroadcastUnconfirmed, wantLookup: 1},
		{name: "lookup malformed", broadcast: ErrChainBroadcastUnderpriced, lookupErr: chain.ErrRPCBadResponse, want: ErrChainBroadcastUnconfirmed, wantLookup: 1},
		{name: "lookup dependency error", broadcast: ErrChainBroadcastUnderpriced, lookupErr: errors.New("https://user:pass@rpc.example.test/secret 0xdeadbeef"), want: ErrChainBroadcastUnconfirmed, wantLookup: 1},
		{name: "lookup cancellation", broadcast: ErrChainBroadcastUnderpriced, lookupErr: context.Canceled, want: context.Canceled, wantLookup: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.broadcastErrs = []error{tc.broadcast}
			h.network.transactionKnown = tc.known
			h.network.transactionErr = tc.lookupErr
			op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, req)
			if tc.want == nil && err != nil {
				t.Fatalf("expected convergence, got %v", err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
			if h.network.transactionCalls != tc.wantLookup {
				t.Fatalf("lookup calls = %d, want %d", h.network.transactionCalls, tc.wantLookup)
			}
			if tc.want != nil {
				if op.Status != ChainOperationStatusSigned {
					t.Fatalf("unconfirmed send must remain signed: %+v", op)
				}
				if h.network.receiptCalls != 0 {
					t.Fatalf("unconfirmed send must not read a receipt: %d", h.network.receiptCalls)
				}
			}
		})
	}
}

type lookupRPC struct {
	mu       sync.Mutex
	response json.RawMessage
	status   int
	calls    int
	hashSent common.Hash
}

func (s *lookupRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID     json.RawMessage   `json:"id"`
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	if req.Method == "eth_chainId" {
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": fmt.Sprintf("0x%x", testExecutorChainID)})
		return
	}
	if req.Method != "eth_getTransactionByHash" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.calls++
	if len(req.Params) == 1 {
		_ = json.Unmarshal(req.Params[0], &s.hashSent)
	}
	response, status := s.response, s.status
	s.mu.Unlock()
	if status != 0 {
		http.Error(w, "", status)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": json.RawMessage(response)})
}

func TestProductionTransactionByHash(t *testing.T) {
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	rawKey := ethcrypto.FromECDSA(key)
	good := signExecutorTransaction(t, rawKey, big.NewInt(int64(testExecutorChainID)), 5, testBZZToken, new(big.Int), []byte{1, 2, 3})
	var goodTx types.Transaction
	if err := goodTx.UnmarshalBinary(good.Raw); err != nil {
		t.Fatalf("decode good tx: %v", err)
	}
	goodJSON, err := json.Marshal(&goodTx)
	if err != nil {
		t.Fatalf("marshal good tx: %v", err)
	}

	newClient := func(t *testing.T, rpc *lookupRPC) *chain.Client {
		t.Helper()
		ts := httptest.NewServer(rpc)
		t.Cleanup(ts.Close)
		rpcURL, _ := url.Parse(ts.URL)
		explorerURL, _ := url.Parse("https://explorer.example.test")
		client, err := chain.NewClient(chain.Config{
			ChainID:         testExecutorChainID,
			Name:            "test",
			RPCURL:          rpcURL,
			BZZToken:        testBZZToken,
			PostageContract: testPostageContract,
			ExplorerURL:     explorerURL,
			NativeSymbol:    "ETH",
			BlockTime:       time.Second,
			QuoteTTL:        time.Minute,
			GasMarginBPS:    100,
			ReceiptTimeout:  time.Second,
		})
		if err != nil {
			t.Fatalf("new client: %v", err)
		}
		return client
	}

	t.Run("known exact transaction", func(t *testing.T) {
		rpc := &lookupRPC{response: goodJSON}
		known, err := newClient(t, rpc).TransactionByHash(context.Background(), good.Hash)
		if err != nil || !known {
			t.Fatalf("known=%v err=%v", known, err)
		}
		if rpc.calls != 1 || rpc.hashSent != good.Hash {
			t.Fatalf("lookup calls=%d hash=%s", rpc.calls, rpc.hashSent)
		}
	})

	t.Run("absent", func(t *testing.T) {
		known, err := newClient(t, &lookupRPC{response: json.RawMessage("null")}).TransactionByHash(context.Background(), good.Hash)
		if err != nil || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})

	t.Run("mismatched identity hash", func(t *testing.T) {
		var fields map[string]any
		if err := json.Unmarshal(goodJSON, &fields); err != nil {
			t.Fatalf("unmarshal fixture: %v", err)
		}
		fields["hash"] = common.HexToHash("0xdead").Hex()
		response, _ := json.Marshal(fields)
		if known, err := newClient(t, &lookupRPC{response: response}).TransactionByHash(context.Background(), good.Hash); !errors.Is(err, chain.ErrRPCBadResponse) || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})

	t.Run("malformed transaction", func(t *testing.T) {
		response, _ := json.Marshal(map[string]any{"hash": good.Hash.Hex(), "type": "0x2"})
		if known, err := newClient(t, &lookupRPC{response: response}).TransactionByHash(context.Background(), good.Hash); !errors.Is(err, chain.ErrRPCBadResponse) || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})

	t.Run("wrong chain id", func(t *testing.T) {
		other := signExecutorTransaction(t, rawKey, big.NewInt(1), 5, testBZZToken, new(big.Int), []byte{1, 2, 3})
		var otherTx types.Transaction
		if err := otherTx.UnmarshalBinary(other.Raw); err != nil {
			t.Fatalf("decode other tx: %v", err)
		}
		response, _ := json.Marshal(&otherTx)
		var fields map[string]any
		_ = json.Unmarshal(response, &fields)
		fields["hash"] = other.Hash.Hex()
		response, _ = json.Marshal(fields)
		if known, err := newClient(t, &lookupRPC{response: response}).TransactionByHash(context.Background(), other.Hash); !errors.Is(err, chain.ErrRPCBadResponse) || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})

	t.Run("dependency failure", func(t *testing.T) {
		if known, err := newClient(t, &lookupRPC{status: http.StatusInternalServerError}).TransactionByHash(context.Background(), good.Hash); !errors.Is(err, chain.ErrRPCUnavailable) || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})

	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if known, err := newClient(t, &lookupRPC{response: goodJSON}).TransactionByHash(ctx, good.Hash); !errors.Is(err, context.Canceled) || known {
			t.Fatalf("known=%v err=%v", known, err)
		}
	})
}

func TestChainExecutorBatchLogBinding(t *testing.T) {
	req := CreateBatchRequest{
		Owner:          common.HexToAddress("0x3333333333333333333333333333333333333333"),
		InitialBalance: bigFromInt(500),
		Depth:          21,
		BucketDepth:    chain.BucketDepth,
		BatchNonce:     [32]byte{0xaa},
		Immutable:      true,
	}
	created := chain.BatchCreated{BatchID: [32]byte{0xbb}, Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}
	for _, tc := range []struct {
		name string
		log  types.Log
	}{
		{name: "cross transaction", log: types.Log{Address: testPostageContract, TxHash: common.HexToHash("0xdead")}},
		{name: "cross block", log: types.Log{Address: testPostageContract, BlockNumber: 999}},
		{name: "removed log", log: types.Log{Address: testPostageContract, Removed: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.decoder.created = created
			h.network.receiptLogs = []types.Log{tc.log}
			if _, _, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req); !errors.Is(err, ErrChainBatchEventMismatch) {
				t.Fatalf("want BatchCreated binding failure, got %v", err)
			}
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusBroadcast {
				t.Fatalf("unbound event must stay retryable: %+v", op)
			}
			if h.decoder.calls != 0 {
				t.Fatalf("unbound log must be rejected before decoding: %d", h.decoder.calls)
			}
		})
	}
}

type barrierFeedKeys struct {
	inner   FeedKeyProvider
	mu      sync.Mutex
	calls   int
	entered chan struct{}
	release chan struct{}
}

func (b *barrierFeedKeys) WithDecryptedFeedKey(ctx context.Context, registryID int64, fn func([]byte) error) error {
	b.mu.Lock()
	b.calls++
	call := b.calls
	b.mu.Unlock()
	return b.inner.WithDecryptedFeedKey(ctx, registryID, func(key []byte) error {
		if call == 1 {
			close(b.entered)
			<-b.release
		}
		return fn(key)
	})
}

type convergenceResult struct {
	op    ChainOperation
	batch *chain.BatchCreated
	err   error
}

func TestChainExecutorConcurrentSameStepConverges(t *testing.T) {
	req := CreateBatchRequest{
		Owner:          common.HexToAddress("0x3333333333333333333333333333333333333333"),
		InitialBalance: bigFromInt(50),
		Depth:          20,
		BucketDepth:    chain.BucketDepth,
		BatchNonce:     [32]byte{0x77},
	}
	created := chain.BatchCreated{BatchID: [32]byte{0x88}, Owner: req.Owner, Depth: req.Depth, BucketDepth: req.BucketDepth, Immutable: req.Immutable}

	assertConverged := func(t *testing.T, h *chainExecutorHarness, a, b convergenceResult, wantBroadcasts, wantReceipts int) {
		t.Helper()
		for _, result := range []convergenceResult{a, b} {
			if result.err != nil {
				t.Fatalf("joining caller returned %v", result.err)
			}
			if result.op.Status != ChainOperationStatusConfirmed {
				t.Fatalf("joining caller did not converge to confirmed: %+v", result.op)
			}
			if result.batch == nil || result.batch.BatchID != created.BatchID {
				t.Fatalf("joining caller lost the durable batch identity: %+v", result.batch)
			}
		}
		rows, err := h.store.ListChainOperationsForRegistry(context.Background(), h.reg.ID)
		if err != nil || len(rows) != 1 || rows[0].Status != ChainOperationStatusConfirmed {
			t.Fatalf("expected one confirmed row: %v rows=%+v", err, rows)
		}
		if h.txs.createCalls != 1 {
			t.Fatalf("signer calls = %d, want 1", h.txs.createCalls)
		}
		if h.network.broadcastCalls != wantBroadcasts {
			t.Fatalf("broadcast calls = %d, want %d", h.network.broadcastCalls, wantBroadcasts)
		}
		if h.network.receiptCalls != wantReceipts {
			t.Fatalf("receipt calls = %d, want %d", h.network.receiptCalls, wantReceipts)
		}
	}

	newHarness := func(t *testing.T) *chainExecutorHarness {
		h := newChainExecutorHarness(t)
		h.decoder.created = created
		h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
		return h
	}

	t.Run("sign transition", func(t *testing.T) {
		h := newHarness(t)
		keys := &barrierFeedKeys{inner: h.service, entered: make(chan struct{}), release: make(chan struct{})}
		h.exec.keys = keys
		results := make(chan convergenceResult, 2)
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		<-keys.entered
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		second := <-results
		close(keys.release)
		first := <-results
		assertConverged(t, h, first, second, 1, 1)
	})

	t.Run("broadcast transition", func(t *testing.T) {
		h := newHarness(t)
		entered := make(chan struct{})
		release := make(chan struct{})
		h.network.broadcastHook = func(call int) {
			if call == 1 {
				close(entered)
				<-release
			}
		}
		results := make(chan convergenceResult, 2)
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		<-entered
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		second := <-results
		close(release)
		first := <-results
		assertConverged(t, h, first, second, 2, 1)
	})

	t.Run("completion transition", func(t *testing.T) {
		h := newHarness(t)
		entered := make(chan struct{})
		release := make(chan struct{})
		h.network.receiptHook = func(call int) {
			if call == 1 {
				close(entered)
				<-release
			}
		}
		results := make(chan convergenceResult, 2)
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		<-entered
		go func() {
			op, batch, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			results <- convergenceResult{op: op, batch: batch, err: err}
		}()
		second := <-results
		close(release)
		first := <-results
		assertConverged(t, h, first, second, 1, 2)
	})
}

const hostilePEMMarker = "BEGIN " + "PRIVATE KEY"

const hostileBoundaryError = "https://user:pass@rpc.example.test/v1?token=supersecret 0xdeadbeefdeadbeef " + hostilePEMMarker + " topsecret"

func assertBoundedExecutorError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("want %v, got %v", want, err)
	}
	msg := err.Error()
	if len(msg) > 200 {
		t.Fatalf("error must be bounded, got %d bytes: %q", len(msg), msg)
	}
	for _, forbidden := range []string{"supersecret", "rpc.example.test", "0xdeadbeef", hostilePEMMarker, "topsecret", "/Users/"} {
		if strings.Contains(msg, forbidden) {
			t.Fatalf("error leaked %q: %q", forbidden, msg)
		}
	}
}

func TestChainExecutorBoundaryErrorsAreBounded(t *testing.T) {
	approveReq := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)}
	createReq := CreateBatchRequest{Owner: common.HexToAddress("0x3333333333333333333333333333333333333333"), InitialBalance: bigFromInt(10), Depth: 20, BucketDepth: 16}

	for _, tc := range []struct {
		name   string
		setup  func(h *chainExecutorHarness)
		run    func(h *chainExecutorHarness) error
		want   error
		status string
	}{
		{
			name: "signer",
			setup: func(h *chainExecutorHarness) {
				h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
					return SignedTransaction{}, errors.New(hostileBoundaryError)
				}
			},
			run: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, approveReq)
				return err
			},
			want:   ErrChainSignerFailed,
			status: ChainOperationStatusReserved,
		},
		{
			name: "broadcast",
			setup: func(h *chainExecutorHarness) {
				h.network.broadcastErrs = []error{errors.New(hostileBoundaryError)}
			},
			run: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, approveReq)
				return err
			},
			want:   ErrChainBroadcastFailed,
			status: ChainOperationStatusSigned,
		},
		{
			name: "lookup",
			setup: func(h *chainExecutorHarness) {
				h.network.broadcastErrs = []error{ErrChainBroadcastUnderpriced}
				h.network.transactionErr = errors.New(hostileBoundaryError)
			},
			run: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, approveReq)
				return err
			},
			want:   ErrChainBroadcastUnconfirmed,
			status: ChainOperationStatusSigned,
		},
		{
			name: "receipt",
			setup: func(h *chainExecutorHarness) {
				h.network.receiptErr = errors.New(hostileBoundaryError)
			},
			run: func(h *chainExecutorHarness) error {
				_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, approveReq)
				return err
			},
			want:   ErrChainReceiptFailed,
			status: ChainOperationStatusBroadcast,
		},
		{
			name: "decoder",
			setup: func(h *chainExecutorHarness) {
				h.decoder.err = errors.New(hostileBoundaryError)
				h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			},
			run: func(h *chainExecutorHarness) error {
				_, _, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, createReq)
				return err
			},
			want:   ErrChainEventFailed,
			status: ChainOperationStatusBroadcast,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			tc.setup(h)
			err := tc.run(h)
			assertBoundedExecutorError(t, err, tc.want)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != tc.status {
				t.Fatalf("status = %s, want %s", op.Status, tc.status)
			}
			durable := string(op.RawTransaction) + derefString(op.TransactionHash) + derefString(op.FailureReason)
			for _, forbidden := range []string{"supersecret", "rpc.example.test", "0xdeadbeef", hostilePEMMarker, "topsecret", "/Users/"} {
				if strings.Contains(durable, forbidden) {
					t.Fatalf("durable row leaked %q", forbidden)
				}
			}
		})
	}
}

type substitutedFeedKeys struct {
	inner FeedKeyProvider
	key   []byte
}

func (s substitutedFeedKeys) WithDecryptedFeedKey(ctx context.Context, registryID int64, fn func([]byte) error) error {
	return s.inner.WithDecryptedFeedKey(ctx, registryID, func([]byte) error {
		return fn(append([]byte(nil), s.key...))
	})
}

func TestChainExecutorFreshSigningRequiresRegistryOwner(t *testing.T) {
	h := newChainExecutorHarness(t)
	h.exec.keys = substitutedFeedKeys{inner: h.service, key: bytes.Repeat([]byte{0x42}, 32)}

	_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender: testPostageContract,
		Amount:  bigFromInt(5),
	})
	assertBoundedExecutorError(t, err, ErrChainSignerFailed)

	op := h.activeOperation(t, h.reg.ID)
	if op.Status != ChainOperationStatusReserved {
		t.Fatalf("status = %s, want reserved", op.Status)
	}
	if op.Nonce != nil || len(op.RawTransaction) != 0 || op.TransactionHash != nil {
		t.Fatalf("wrong key persisted signed material: %+v", op)
	}
	if h.txs.approveCalls != 0 {
		t.Fatalf("wrong key was used to sign: calls=%d", h.txs.approveCalls)
	}
	if h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
		t.Fatalf("wrong key reached chain: broadcasts=%d receipts=%d", h.network.broadcastCalls, h.network.receiptCalls)
	}
}

func TestChainExecutorCanonicalizesSignerSentinelWrappers(t *testing.T) {
	h := newChainExecutorHarness(t)
	hostile := strings.Repeat("hostile-wrapper-", 20) + "supersecret rpc.example.test " + hostilePEMMarker
	h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
		return SignedTransaction{}, fmt.Errorf("%s: %w", hostile, ErrChainTransactionInvalid)
	}

	_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender: testPostageContract,
		Amount:  bigFromInt(5),
	})
	if err != ErrChainTransactionInvalid {
		t.Fatalf("want exact ErrChainTransactionInvalid, got %v", err)
	}
	assertBoundedExecutorError(t, err, ErrChainTransactionInvalid)

	op := h.activeOperation(t, h.reg.ID)
	if op.Status != ChainOperationStatusReserved {
		t.Fatalf("status = %s, want reserved", op.Status)
	}
	if op.Nonce != nil || len(op.RawTransaction) != 0 || op.TransactionHash != nil {
		t.Fatalf("wrapped signer error persisted signed material: %+v", op)
	}
	durable := string(op.RawTransaction) + derefString(op.TransactionHash) + derefString(op.FailureReason)
	for _, forbidden := range []string{"hostile-wrapper", "supersecret", "rpc.example.test", hostilePEMMarker, "/Users/"} {
		if strings.Contains(durable, forbidden) {
			t.Fatalf("durable row leaked %q", forbidden)
		}
	}
	if h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
		t.Fatalf("wrapped signer error reached chain: broadcasts=%d receipts=%d", h.network.broadcastCalls, h.network.receiptCalls)
	}
}

type boundarySentinel struct {
	name string
	err  error
}

func executorBoundarySentinels() []boundarySentinel {
	return []boundarySentinel{
		{"broadcast known", ErrChainBroadcastKnown},
		{"broadcast underpriced", ErrChainBroadcastUnderpriced},
		{"transaction pending", ErrChainTransactionPending},
		{"transaction reverted", ErrChainTransactionReverted},
		{"receipt mismatch", ErrChainReceiptMismatch},
		{"batch event mismatch", ErrChainBatchEventMismatch},
		{"transaction invalid", ErrChainTransactionInvalid},
		{"broadcast unconfirmed", ErrChainBroadcastUnconfirmed},
		{"broadcast failed", ErrChainBroadcastFailed},
		{"signer failed", ErrChainSignerFailed},
		{"lookup failed", ErrChainLookupFailed},
		{"receipt failed", ErrChainReceiptFailed},
		{"event failed", ErrChainEventFailed},
		{"executor failed", ErrChainExecutorFailed},
		{"operation invalid", ErrChainOperationInvalid},
		{"operation active", ErrChainOperationActive},
		{"operation not found", ErrChainOperationNotFound},
		{"operation transition", ErrChainOperationTransition},
		{"operation terminal", ErrChainOperationTerminal},
		{"operation receipt conflict", ErrChainOperationReceiptConflict},
	}
}

func wrapBoundarySentinel(err error) error {
	return fmt.Errorf("%s: %w", hostileBoundaryError, err)
}

func assertNoDurableHostileText(t *testing.T, op ChainOperation) {
	t.Helper()
	durable := string(op.RawTransaction) + derefString(op.TransactionHash) + derefString(op.FailureReason)
	for _, forbidden := range []string{"supersecret", "rpc.example.test", "0xdeadbeef", hostilePEMMarker, "topsecret", "/Users/"} {
		if strings.Contains(durable, forbidden) {
			t.Fatalf("durable row leaked %q", forbidden)
		}
	}
}

func TestChainExecutorSignerBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
				return SignedTransaction{}, wrapBoundarySentinel(tc.err)
			}

			_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender: testPostageContract,
				Amount:  bigFromInt(5),
			})
			want := ErrChainSignerFailed
			if errors.Is(tc.err, ErrChainTransactionInvalid) {
				want = ErrChainTransactionInvalid
			}
			if err != want {
				t.Fatalf("want exact %v, got %v", want, err)
			}
			assertBoundedExecutorError(t, err, want)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusReserved {
				t.Fatalf("status = %s, want reserved", op.Status)
			}
			if op.Nonce != nil || len(op.RawTransaction) != 0 || op.TransactionHash != nil {
				t.Fatalf("signer sentinel persisted signed material: %+v", op)
			}
			assertNoDurableHostileText(t, op)
			if h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
				t.Fatalf("signer sentinel reached chain: broadcasts=%d receipts=%d", h.network.broadcastCalls, h.network.receiptCalls)
			}
		})
	}
}

func TestChainExecutorReceiptBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.receiptErr = wrapBoundarySentinel(tc.err)

			_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender: testPostageContract,
				Amount:  bigFromInt(5),
			})
			if err != ErrChainReceiptFailed {
				t.Fatalf("want exact ErrChainReceiptFailed, got %v", err)
			}
			assertBoundedExecutorError(t, err, ErrChainReceiptFailed)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusBroadcast {
				t.Fatalf("status = %s, want broadcast", op.Status)
			}
			if op.ReceiptStatus != nil || op.ReceiptBlockNumber != nil {
				t.Fatalf("receipt sentinel produced terminal receipt state: %+v", op)
			}
			if h.network.broadcastCalls != 1 || h.network.receiptCalls != 1 {
				t.Fatalf("unexpected chain calls: broadcasts=%d receipts=%d", h.network.broadcastCalls, h.network.receiptCalls)
			}
			assertNoDurableHostileText(t, op)
		})
	}
}

func TestChainExecutorBroadcastBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.broadcastErrs = []error{wrapBoundarySentinel(tc.err)}

			_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender: testPostageContract,
				Amount:  bigFromInt(5),
			})
			owned := errors.Is(tc.err, ErrChainBroadcastKnown) || errors.Is(tc.err, ErrChainBroadcastUnderpriced)
			if owned {
				if err != nil {
					t.Fatalf("owned broadcast classification failed: %v", err)
				}
				if h.network.receiptCalls != 1 {
					t.Fatalf("owned broadcast must check receipt once: %d", h.network.receiptCalls)
				}
				return
			}
			if err != ErrChainBroadcastFailed {
				t.Fatalf("want exact ErrChainBroadcastFailed, got %v", err)
			}
			assertBoundedExecutorError(t, err, ErrChainBroadcastFailed)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusSigned {
				t.Fatalf("status = %s, want signed", op.Status)
			}
			if h.network.receiptCalls != 0 {
				t.Fatalf("failed broadcast checked receipt: %d", h.network.receiptCalls)
			}
			assertNoDurableHostileText(t, op)
		})
	}
}

func TestChainExecutorTransactionLookupBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.broadcastErrs = []error{ErrChainBroadcastUnderpriced}
			h.network.transactionErr = wrapBoundarySentinel(tc.err)

			_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender: testPostageContract,
				Amount:  bigFromInt(5),
			})
			if err != ErrChainBroadcastUnconfirmed {
				t.Fatalf("want exact ErrChainBroadcastUnconfirmed, got %v", err)
			}
			assertBoundedExecutorError(t, err, ErrChainBroadcastUnconfirmed)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusSigned {
				t.Fatalf("status = %s, want signed", op.Status)
			}
			if h.network.receiptCalls != 0 {
				t.Fatalf("failed lookup checked receipt: %d", h.network.receiptCalls)
			}
			assertNoDurableHostileText(t, op)
		})
	}
}

func TestChainExecutorDecoderBoundarySentinelAllowlist(t *testing.T) {
	req := CreateBatchRequest{
		Owner:          common.HexToAddress("0x3333333333333333333333333333333333333333"),
		InitialBalance: bigFromInt(10),
		Depth:          20,
		BucketDepth:    16,
	}
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			h.decoder.err = wrapBoundarySentinel(tc.err)

			_, _, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, req)
			if err != ErrChainEventFailed {
				t.Fatalf("want exact ErrChainEventFailed, got %v", err)
			}
			assertBoundedExecutorError(t, err, ErrChainEventFailed)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusBroadcast {
				t.Fatalf("status = %s, want broadcast", op.Status)
			}
			if op.ReceiptStatus != nil || op.ReceiptBlockNumber != nil {
				t.Fatalf("decoder sentinel produced terminal receipt state: %+v", op)
			}
			assertNoDurableHostileText(t, op)
		})
	}
}

type failingFeedKeys struct {
	err error
}

func (f failingFeedKeys) WithDecryptedFeedKey(context.Context, int64, func([]byte) error) error {
	return f.err
}

func TestChainExecutorKeyBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.exec.keys = failingFeedKeys{err: wrapBoundarySentinel(tc.err)}

			_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{
				Spender: testPostageContract,
				Amount:  bigFromInt(5),
			})
			want := ErrChainSignerFailed
			if errors.Is(tc.err, ErrChainTransactionInvalid) {
				want = ErrChainTransactionInvalid
			}
			if err != want {
				t.Fatalf("want exact %v, got %v", want, err)
			}
			assertBoundedExecutorError(t, err, want)
			op := h.activeOperation(t, h.reg.ID)
			if op.Status != ChainOperationStatusReserved {
				t.Fatalf("status = %s, want reserved", op.Status)
			}
			if op.Nonce != nil || len(op.RawTransaction) != 0 || op.TransactionHash != nil {
				t.Fatalf("key boundary sentinel persisted signed material: %+v", op)
			}
			assertNoDurableHostileText(t, op)
			if h.txs.approveCalls != 0 || h.network.broadcastCalls != 0 || h.network.receiptCalls != 0 {
				t.Fatalf("key boundary sentinel reached signer/chain: sign=%d broadcast=%d receipt=%d", h.txs.approveCalls, h.network.broadcastCalls, h.network.receiptCalls)
			}
		})
	}
}

func TestChainExecutorLookupBoundarySentinelAllowlist(t *testing.T) {
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			if got := lookupBoundaryError(context.Background(), wrapBoundarySentinel(tc.err)); got != ErrChainLookupFailed {
				t.Fatalf("want exact ErrChainLookupFailed, got %v", got)
			}
		})
	}
}

func TestChainExecutorStoreBoundarySentinelAllowlist(t *testing.T) {
	owned := map[error]bool{
		ErrChainOperationInvalid:         true,
		ErrChainOperationActive:          true,
		ErrChainOperationNotFound:        true,
		ErrChainOperationTransition:      true,
		ErrChainOperationTerminal:        true,
		ErrChainOperationReceiptConflict: true,
	}
	for _, tc := range executorBoundarySentinels() {
		t.Run(tc.name, func(t *testing.T) {
			want := error(ErrChainExecutorFailed)
			if owned[tc.err] {
				want = tc.err
			}
			if got := storeBoundaryError(context.Background(), wrapBoundarySentinel(tc.err), ErrChainExecutorFailed); got != want {
				t.Fatalf("want exact %v, got %v", want, got)
			}
		})
	}
}

func TestChainExecutorPreservesContextErrors(t *testing.T) {
	t.Run("cancelled before start", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := h.exec.ExecuteApprove(ctx, h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
		assertBoundedExecutorError(t, err, context.Canceled)
	})

	t.Run("signer deadline", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
			return SignedTransaction{}, context.DeadlineExceeded
		}
		_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
		assertBoundedExecutorError(t, err, context.DeadlineExceeded)
	})

	t.Run("receipt cancellation", func(t *testing.T) {
		h := newChainExecutorHarness(t)
		h.network.receiptErr = context.Canceled
		_, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(1)})
		assertBoundedExecutorError(t, err, context.Canceled)
	})
}
