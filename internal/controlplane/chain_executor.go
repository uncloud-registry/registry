package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
)

// ReceiptState, ReceiptStatus, and the receipt vocabulary are the chain
// package's authoritative read-path types. Aliasing them here keeps the
// executor boundary minimal without duplicating receipt semantics.
type (
	ReceiptState  = chainpkg.ReceiptState
	ReceiptStatus = chainpkg.ReceiptStatus
)

const (
	ReceiptPending  = chainpkg.ReceiptPending
	ReceiptSuccess  = chainpkg.ReceiptSuccess
	ReceiptReverted = chainpkg.ReceiptReverted
)

// SignedTransaction is the serialized, signed transaction the executor
// persists before any broadcast. It never carries a private key.
type SignedTransaction struct {
	Raw   []byte
	Hash  common.Hash
	Nonce uint64
	To    common.Address
	Value *big.Int
}

// ApproveRequest is the ERC-20 approve(spender, amount) transaction request.
// Nonce and PrivateKey are filled by the executor inside WithDecryptedFeedKey;
// callers must not populate them.
type ApproveRequest struct {
	Spender    common.Address
	Amount     *big.Int
	GasLimit   uint64
	GasFeeCap  *big.Int
	GasTipCap  *big.Int
	Nonce      uint64
	PrivateKey []byte
}

// CreateBatchRequest is the PostageStamp createBatch(...) transaction request.
// BatchNonce is the on-chain 32-byte batch nonce; Nonce is the account
// transaction nonce. Nonce and PrivateKey are filled by the executor.
type CreateBatchRequest struct {
	Owner          common.Address
	InitialBalance *big.Int
	Depth          uint8
	BucketDepth    uint8
	BatchNonce     [32]byte
	Immutable      bool
	GasLimit       uint64
	GasFeeCap      *big.Int
	GasTipCap      *big.Int
	Nonce          uint64
	PrivateKey     []byte
}

// TopUpRequest is the PostageStamp topUp(batchID, amountPerChunk) transaction
// request. Nonce and PrivateKey are filled by the executor.
type TopUpRequest struct {
	BatchID        [32]byte
	AmountPerChunk *big.Int
	GasLimit       uint64
	GasFeeCap      *big.Int
	GasTipCap      *big.Int
	Nonce          uint64
	PrivateKey     []byte
}

// PostageTransactions is the minimal signing boundary the executor consumes.
// Implementations construct and sign canonical transactions; they never retain
// or expose the transient private key.
type PostageTransactions interface {
	Approve(ApproveRequest) (SignedTransaction, error)
	CreateBatch(CreateBatchRequest) (SignedTransaction, error)
	TopUp(TopUpRequest) (SignedTransaction, error)
}

// TransactionNetwork is the minimal broadcast/receipt boundary. Broadcast
// implementations SHOULD wrap the fixed idempotent outcomes below so a retry
// of identical bytes is not misclassified as a new failure.
type TransactionNetwork interface {
	Broadcast(context.Context, []byte) error
	Receipt(context.Context, common.Hash) (ReceiptState, error)
}

// Fixed, data-free broadcast classifications. "Already known" and
// "replacement underpriced" are idempotent outcomes for the identical raw
// transaction: the previously broadcast bytes are already in the mempool.
var (
	ErrChainBroadcastKnown       = errors.New("controlplane: chain transaction already known")
	ErrChainBroadcastUnderpriced = errors.New("controlplane: chain transaction replacement underpriced")
	ErrChainTransactionPending   = errors.New("controlplane: chain transaction receipt is pending")
	ErrChainTransactionReverted  = errors.New("controlplane: chain transaction reverted")
	ErrChainReceiptMismatch      = errors.New("controlplane: chain receipt does not match the operation")
	ErrChainBatchEventMismatch   = errors.New("controlplane: BatchCreated event does not match the request")
)

const chainTransactionRevertedReason = "chain transaction reverted"

// BatchCreatedDecoder verifies a successful createBatch receipt. The chain
// read client implements this with its pinned PostageStamp ABI: it requires the
// configured postage contract, the exact BatchCreated topic, and the expected
// owner/depth/bucketDepth/immutable fields.
type BatchCreatedDecoder interface {
	DecodeBatchCreated([]types.Log, chainpkg.BatchCreatedExpectation) (chainpkg.BatchCreated, error)
}

// FeedKeyProvider is the Service key boundary the executor consumes. It hands
// over mutable plaintext bytes only for the duration of the callback and wipes
// them afterwards.
type FeedKeyProvider interface {
	WithDecryptedFeedKey(context.Context, int64, func([]byte) error) error
}

// ChainExecutorConfig carries the immutable chain facts needed to validate a
// createBatch receipt.
type ChainExecutorConfig struct {
	PostageContract common.Address
	BatchCreated    BatchCreatedDecoder
}

// ChainExecutor owns the durable approve/create/top-up state machine. It
// constructs and signs only after the reserved row is committed, persists the
// signed bytes before broadcasting, and never allocates a second nonce for an
// already-signed operation.
type ChainExecutor struct {
	store           *Store
	keys            FeedKeyProvider
	transactions    PostageTransactions
	network         TransactionNetwork
	postageContract common.Address
	batchCreated    BatchCreatedDecoder
}

func NewChainExecutor(store *Store, keys FeedKeyProvider, transactions PostageTransactions, network TransactionNetwork, cfg ChainExecutorConfig) (*ChainExecutor, error) {
	if store == nil || keys == nil || transactions == nil || network == nil {
		return nil, errors.New("chain executor: store, key provider, transactions, and network are required")
	}
	if cfg.PostageContract == (common.Address{}) {
		return nil, errors.New("chain executor: postage contract is required")
	}
	return &ChainExecutor{
		store:           store,
		keys:            keys,
		transactions:    transactions,
		network:         network,
		postageContract: cfg.PostageContract,
		batchCreated:    cfg.BatchCreated,
	}, nil
}

type batchExpectation struct {
	owner       common.Address
	depth       uint8
	bucketDepth uint8
	immutable   bool
}

// ExecuteApprove durably executes an approve step for kind buy or topup.
func (e *ChainExecutor) ExecuteApprove(ctx context.Context, registryID int64, kind string, req ApproveRequest) (ChainOperation, error) {
	if kind != ChainOperationKindBuy && kind != ChainOperationKindTopUp {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	op, _, err := e.execute(ctx, registryID, kind, ChainOperationStepApprove, nil, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.Approve(req)
	})
	return op, err
}

// ExecuteCreateBatch durably executes the createBatch step. A successful
// receipt is returned only after the exact BatchCreated event is verified.
func (e *ChainExecutor) ExecuteCreateBatch(ctx context.Context, registryID int64, req CreateBatchRequest) (ChainOperation, *chainpkg.BatchCreated, error) {
	expect := &batchExpectation{
		owner:       req.Owner,
		depth:       req.Depth,
		bucketDepth: req.BucketDepth,
		immutable:   req.Immutable,
	}
	return e.execute(ctx, registryID, ChainOperationKindBuy, ChainOperationStepCreate, expect, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.CreateBatch(req)
	})
}

// ExecuteTopUp durably executes the topUp step.
func (e *ChainExecutor) ExecuteTopUp(ctx context.Context, registryID int64, req TopUpRequest) (ChainOperation, error) {
	op, _, err := e.execute(ctx, registryID, ChainOperationKindTopUp, ChainOperationStepTopUp, nil, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.TopUp(req)
	})
	return op, err
}

func (e *ChainExecutor) execute(ctx context.Context, registryID int64, kind, step string, expect *batchExpectation, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, *chainpkg.BatchCreated, error) {
	op, err := e.acquire(ctx, registryID, kind, step)
	if err != nil {
		return ChainOperation{}, nil, err
	}
	switch op.Status {
	case ChainOperationStatusConfirmed:
		if expect != nil {
			created, err := replayBatchCreated(op)
			return op, created, err
		}
		return op, nil, nil
	case ChainOperationStatusFailed:
		if op.ReceiptStatus != nil && *op.ReceiptStatus == 0 {
			return op, nil, ErrChainTransactionReverted
		}
		return op, nil, ErrChainOperationTerminal
	case ChainOperationStatusReserved:
		op, err = e.sign(ctx, op, build)
		if err != nil {
			return op, nil, err
		}
	case ChainOperationStatusSigned, ChainOperationStatusBroadcast:
		// Signed bytes are immutable: never sign again, even on retry.
	default:
		return op, nil, ErrChainOperationTransition
	}

	if op.Status == ChainOperationStatusSigned || op.Status == ChainOperationStatusBroadcast {
		if err := e.broadcast(ctx, op); err != nil {
			return op, nil, err
		}
		op, err = e.store.MarkChainOperationBroadcast(ctx, op.ID)
		if err != nil {
			// A concurrent worker may have completed the row between our
			// broadcast and the status write. Reload and honor the terminal
			// result instead of surfacing a spurious transition failure.
			if reloaded, rerr := e.store.GetChainOperation(ctx, op.ID); rerr == nil {
				if reloaded.Status == ChainOperationStatusConfirmed {
					return reloaded, nil, nil
				}
				if reloaded.Status == ChainOperationStatusFailed {
					return reloaded, nil, ErrChainTransactionReverted
				}
			}
			return op, nil, err
		}
	}
	if op.Status != ChainOperationStatusBroadcast {
		return op, nil, ErrChainOperationTransition
	}
	if op.TransactionHash == nil {
		return op, nil, ErrChainOperationInvalid
	}

	receipt, err := e.fetchReceipt(ctx, common.HexToHash(*op.TransactionHash))
	if err != nil {
		// Pending/timeout and transport errors leave the row broadcast so the
		// identical transaction can be checked again on the next attempt.
		return op, nil, err
	}
	created, err := e.verifyReceipt(op, receipt, expect)
	if err != nil {
		return op, nil, err
	}
	data, err := encodeChainReceiptData(receipt, created)
	if err != nil {
		return op, nil, err
	}

	if receipt.Status == ReceiptReverted {
		op, err = e.store.CompleteChainOperation(ctx, op.ID, 0, int64(receipt.BlockNumber), data, chainTransactionRevertedReason)
		if err != nil {
			return op, nil, err
		}
		return op, nil, ErrChainTransactionReverted
	}
	op, err = e.store.CompleteChainOperation(ctx, op.ID, 1, int64(receipt.BlockNumber), data, "")
	if err != nil {
		return op, nil, err
	}
	return op, created, nil
}

func (e *ChainExecutor) acquire(ctx context.Context, registryID int64, kind, step string) (ChainOperation, error) {
	op, found, err := e.store.ActiveChainOperation(ctx, registryID)
	if err != nil {
		return ChainOperation{}, err
	}
	if found {
		if op.Kind != kind || op.Step != step {
			return op, ErrChainOperationActive
		}
		return op, nil
	}

	// A terminal row for the immediately preceding identical step is a
	// completion replay: return it rather than starting a duplicate logical
	// operation. Lifecycle steps always interleave (approve before create or
	// topup), so a genuinely new step is never mistaken for a replay.
	latest, ok, err := e.store.LatestChainOperation(ctx, registryID)
	if err != nil {
		return ChainOperation{}, err
	}
	if ok && latest.Kind == kind && latest.Step == step &&
		(latest.Status == ChainOperationStatusConfirmed || latest.Status == ChainOperationStatusFailed) {
		return latest, nil
	}

	op, err = e.store.ReserveChainOperation(ctx, registryID, kind, step)
	if err == nil {
		return op, nil
	}
	if !errors.Is(err, ErrChainOperationActive) {
		return ChainOperation{}, err
	}
	// Another worker won the reserve race. If it reserved the same step, join
	// it; otherwise report the active conflict.
	op, found, rerr := e.store.ActiveChainOperation(ctx, registryID)
	if rerr != nil {
		return ChainOperation{}, rerr
	}
	if found && op.Kind == kind && op.Step == step {
		return op, nil
	}
	return op, ErrChainOperationActive
}

func (e *ChainExecutor) sign(ctx context.Context, op ChainOperation, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, error) {
	var signedOp ChainOperation
	err := e.keys.WithDecryptedFeedKey(ctx, op.RegistryID, func(key []byte) error {
		updated, err := e.store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
			signed, err := build(nonce, key)
			if err != nil {
				return nil, "", err
			}
			if signed.Nonce != nonce {
				return nil, "", fmt.Errorf("chain executor: signer returned nonce %d, allocated %d", signed.Nonce, nonce)
			}
			if len(signed.Raw) == 0 || signed.Hash == (common.Hash{}) {
				return nil, "", errors.New("chain executor: signer returned an empty transaction")
			}
			return signed.Raw, signed.Hash.Hex(), nil
		})
		if err != nil {
			return err
		}
		signedOp = updated
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrChainOperationTransition) {
			// A concurrent worker signed (or advanced) the same reserved row
			// while this one was waiting on the writer lock. Continue from the
			// durable state rather than attempting a second signature.
			if reloaded, rerr := e.store.GetChainOperation(ctx, op.ID); rerr == nil && reloaded.Status != ChainOperationStatusReserved {
				return reloaded, nil
			}
		}
		return op, err
	}
	return signedOp, nil
}

func (e *ChainExecutor) broadcast(ctx context.Context, op ChainOperation) error {
	if len(op.RawTransaction) == 0 {
		return ErrChainOperationInvalid
	}
	err := e.network.Broadcast(ctx, op.RawTransaction)
	if err == nil || isIdempotentBroadcast(err) {
		return nil
	}
	return fmt.Errorf("chain executor: broadcast: %w", err)
}

func isIdempotentBroadcast(err error) bool {
	return errors.Is(err, ErrChainBroadcastKnown) ||
		errors.Is(err, ErrChainBroadcastUnderpriced) ||
		errors.Is(err, chainpkg.ErrTransactionAlreadyKnown) ||
		errors.Is(err, chainpkg.ErrTransactionReplacementUnderpriced)
}

func (e *ChainExecutor) fetchReceipt(ctx context.Context, hash common.Hash) (ReceiptState, error) {
	return e.network.Receipt(ctx, hash)
}

func (e *ChainExecutor) verifyReceipt(op ChainOperation, receipt ReceiptState, expect *batchExpectation) (*chainpkg.BatchCreated, error) {
	if op.TransactionHash == nil {
		return nil, ErrChainOperationInvalid
	}
	want := common.HexToHash(*op.TransactionHash)
	if receipt.TxHash != want {
		return nil, ErrChainReceiptMismatch
	}

	switch receipt.Status {
	case ReceiptPending:
		return nil, ErrChainTransactionPending
	case ReceiptReverted:
		return nil, nil
	case ReceiptSuccess:
		if expect == nil {
			return nil, nil
		}
		if e.batchCreated == nil {
			return nil, errors.New("chain executor: BatchCreated decoder is not configured")
		}
		expected := chainpkg.BatchCreatedExpectation{
			Owner:       expect.owner,
			Depth:       expect.depth,
			BucketDepth: expect.bucketDepth,
			Immutable:   expect.immutable,
		}
		created, err := e.batchCreated.DecodeBatchCreated(receipt.Logs, expected)
		if err != nil {
			return nil, err
		}
		contractLog := false
		for _, log := range receipt.Logs {
			if log.Address == e.postageContract {
				contractLog = true
				break
			}
		}
		if !contractLog ||
			created.BatchID == ([32]byte{}) ||
			created.Owner != expected.Owner ||
			created.Depth != expected.Depth ||
			created.BucketDepth != expected.BucketDepth ||
			created.Immutable != expected.Immutable {
			return nil, ErrChainBatchEventMismatch
		}
		return &created, nil
	default:
		return nil, ErrChainReceiptMismatch
	}
}

type chainReceiptBatch struct {
	BatchID     string `json:"batchId"`
	Owner       string `json:"owner"`
	Depth       uint8  `json:"depth"`
	BucketDepth uint8  `json:"bucketDepth"`
	Immutable   bool   `json:"immutable"`
}

type chainReceiptRecord struct {
	Status      int                `json:"status"`
	BlockNumber uint64             `json:"blockNumber"`
	Batch       *chainReceiptBatch `json:"batch,omitempty"`
}

func encodeChainReceiptData(receipt ReceiptState, created *chainpkg.BatchCreated) ([]byte, error) {
	record := chainReceiptRecord{Status: int(receipt.Status), BlockNumber: receipt.BlockNumber}
	if created != nil {
		record.Batch = &chainReceiptBatch{
			BatchID:     common.Hash(created.BatchID).Hex(),
			Owner:       created.Owner.Hex(),
			Depth:       created.Depth,
			BucketDepth: created.BucketDepth,
			Immutable:   created.Immutable,
		}
	}
	return json.Marshal(record)
}

// replayBatchCreated reconstructs the verified BatchCreated identity persisted
// atomically with a successful create completion, so a retry after the
// completion commit can still return the batch ID produced by this operation.
func replayBatchCreated(op ChainOperation) (*chainpkg.BatchCreated, error) {
	if op.Step != ChainOperationStepCreate || len(op.ReceiptData) == 0 {
		return nil, nil
	}
	var record chainReceiptRecord
	if err := json.Unmarshal(op.ReceiptData, &record); err != nil {
		return nil, ErrChainReceiptMismatch
	}
	if record.Batch == nil {
		return nil, nil
	}
	batchID := common.HexToHash(record.Batch.BatchID)
	if batchID == (common.Hash{}) {
		return nil, ErrChainReceiptMismatch
	}
	return &chainpkg.BatchCreated{
		BatchID:     [32]byte(batchID),
		Owner:       common.HexToAddress(record.Batch.Owner),
		Depth:       record.Batch.Depth,
		BucketDepth: record.Batch.BucketDepth,
		Immutable:   record.Batch.Immutable,
	}, nil
}

// ---------------------------------------------------------------------------
// Production transaction constructor/signer
// ---------------------------------------------------------------------------

// ChainTransactionConfig is the immutable chain identity used to build
// canonical approve/createBatch/topUp transactions. Construction performs no
// network access, signing, or spending.
type ChainTransactionConfig struct {
	ChainID         *big.Int
	BZZToken        common.Address
	PostageContract common.Address
}

type chainPostageTransactions struct {
	chainID *big.Int
	bzz     common.Address
	postage common.Address
}

// NewPostageTransactions returns the production PostageTransactions boundary
// over the pinned chain ABI encoders. It only constructs and signs; it never
// dials, broadcasts, or spends.
func NewPostageTransactions(cfg ChainTransactionConfig) (PostageTransactions, error) {
	if cfg.ChainID == nil || cfg.ChainID.Sign() <= 0 {
		return nil, errors.New("chain transactions: chain id must be positive")
	}
	if cfg.BZZToken == (common.Address{}) || cfg.PostageContract == (common.Address{}) {
		return nil, errors.New("chain transactions: token and postage contract are required")
	}
	return &chainPostageTransactions{
		chainID: new(big.Int).Set(cfg.ChainID),
		bzz:     cfg.BZZToken,
		postage: cfg.PostageContract,
	}, nil
}

func (b *chainPostageTransactions) Approve(req ApproveRequest) (SignedTransaction, error) {
	data, err := chainpkg.EncodeApprove(req.Spender, req.Amount)
	if err != nil {
		return SignedTransaction{}, err
	}
	return b.sign(b.bzz, data, req.Nonce, req.PrivateKey, req.GasLimit, req.GasFeeCap, req.GasTipCap)
}

func (b *chainPostageTransactions) CreateBatch(req CreateBatchRequest) (SignedTransaction, error) {
	if req.BucketDepth != chainpkg.BucketDepth {
		return SignedTransaction{}, errors.New("chain transactions: bucket depth must be 16")
	}
	data, err := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
	if err != nil {
		return SignedTransaction{}, err
	}
	return b.sign(b.postage, data, req.Nonce, req.PrivateKey, req.GasLimit, req.GasFeeCap, req.GasTipCap)
}

func (b *chainPostageTransactions) TopUp(req TopUpRequest) (SignedTransaction, error) {
	data, err := chainpkg.EncodeTopUp(req.BatchID, req.AmountPerChunk)
	if err != nil {
		return SignedTransaction{}, err
	}
	return b.sign(b.postage, data, req.Nonce, req.PrivateKey, req.GasLimit, req.GasFeeCap, req.GasTipCap)
}

func (b *chainPostageTransactions) sign(to common.Address, data []byte, nonce uint64, key []byte, gasLimit uint64, gasFeeCap, gasTipCap *big.Int) (SignedTransaction, error) {
	if len(key) == 0 {
		return SignedTransaction{}, errors.New("chain transactions: private key is required")
	}
	priv, err := ethcrypto.ToECDSA(key)
	if err != nil {
		return SignedTransaction{}, errors.New("chain transactions: invalid private key")
	}
	tip := new(big.Int)
	if gasTipCap != nil {
		tip.Set(gasTipCap)
	}
	fee := new(big.Int)
	if gasFeeCap != nil {
		fee.Set(gasFeeCap)
	}
	toCopy := to
	tx := types.NewTx(&types.DynamicFeeTx{
		ChainID:   b.chainID,
		Nonce:     nonce,
		GasTipCap: tip,
		GasFeeCap: fee,
		Gas:       gasLimit,
		To:        &toCopy,
		Value:     new(big.Int),
		Data:      data,
	})
	signed, err := types.SignTx(tx, types.LatestSignerForChainID(b.chainID), priv)
	if err != nil {
		return SignedTransaction{}, errors.New("chain transactions: signing failed")
	}
	raw, err := signed.MarshalBinary()
	if err != nil {
		return SignedTransaction{}, errors.New("chain transactions: encoding signed transaction failed")
	}
	return SignedTransaction{
		Raw:   raw,
		Hash:  signed.Hash(),
		Nonce: nonce,
		To:    to,
		Value: new(big.Int),
	}, nil
}
