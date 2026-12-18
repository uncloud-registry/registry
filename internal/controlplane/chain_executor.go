package controlplane

import (
	"bytes"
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
	TransactionByHash(context.Context, common.Hash) (bool, error)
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
	ErrChainTransactionInvalid   = errors.New("controlplane: chain transaction does not match the operation")
	ErrChainBroadcastUnconfirmed = errors.New("controlplane: chain broadcast outcome is unconfirmed")
	ErrChainBroadcastFailed      = errors.New("controlplane: chain broadcast failed")
	ErrChainSignerFailed         = errors.New("controlplane: chain signer failed")
	ErrChainLookupFailed         = errors.New("controlplane: chain lookup failed")
	ErrChainReceiptFailed        = errors.New("controlplane: chain receipt lookup failed")
	ErrChainEventFailed          = errors.New("controlplane: chain event verification failed")
	ErrChainExecutorFailed       = errors.New("controlplane: chain executor failed")
	ErrPostageGasEstimateFailed  = errors.New("controlplane: postage gas estimate failed")
	ErrPostageGasBudgetExceeded  = errors.New("controlplane: postage gas budget exceeded")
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
	ChainID         uint64
	BZZToken        common.Address
	PostageContract common.Address
	BatchCreated    BatchCreatedDecoder
	GasMarginBPS    uint32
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
	chainID         uint64
	bzzToken        common.Address
	postageContract common.Address
	batchCreated    BatchCreatedDecoder
	gasMarginBPS    uint32
}

func NewChainExecutor(store *Store, keys FeedKeyProvider, transactions PostageTransactions, network TransactionNetwork, cfg ChainExecutorConfig) (*ChainExecutor, error) {
	if store == nil || keys == nil || transactions == nil || network == nil {
		return nil, errors.New("chain executor: store, key provider, transactions, and network are required")
	}
	if cfg.ChainID == 0 || cfg.BZZToken == (common.Address{}) || cfg.PostageContract == (common.Address{}) {
		return nil, errors.New("chain executor: chain id, token, and postage contract are required")
	}
	return &ChainExecutor{
		store:           store,
		keys:            keys,
		transactions:    transactions,
		network:         network,
		chainID:         cfg.ChainID,
		bzzToken:        cfg.BZZToken,
		postageContract: cfg.PostageContract,
		batchCreated:    cfg.BatchCreated,
		gasMarginBPS:    cfg.GasMarginBPS,
	}, nil
}

type chainGasEstimator interface {
	EstimateGas(context.Context, common.Address, common.Address, []byte) (uint64, error)
}

func (e *ChainExecutor) estimatePostageGas(ctx context.Context, owner common.Address, data []byte, budget uint64, operation string) (uint64, error) {
	estimator, ok := e.network.(chainGasEstimator)
	if !ok {
		return 0, fmt.Errorf("%w: %w: %s gas estimate unavailable", ErrChainExecutorFailed, ErrPostageGasEstimateFailed, operation)
	}
	estimate, err := estimator.EstimateGas(ctx, owner, e.postageContract, data)
	if err != nil {
		return 0, fmt.Errorf("%w: %w: %s gas estimate failed: %w", ErrChainExecutorFailed, ErrPostageGasEstimateFailed, operation, err)
	}
	limit, fits := gasLimitWithMargin(estimate, e.gasMarginBPS)
	if !fits || limit > budget {
		return 0, fmt.Errorf("%w: %w: %s gas estimate %d exceeds quoted budget %d", ErrChainExecutorFailed, ErrPostageGasBudgetExceeded, operation, limit, budget)
	}
	return limit, nil
}

func (e *ChainExecutor) EstimateCreateBatchGas(ctx context.Context, req CreateBatchRequest, budget uint64) (uint64, error) {
	data, err := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
	if err != nil {
		return 0, err
	}
	return e.estimatePostageGas(ctx, req.Owner, data, budget, "createBatch")
}

func (e *ChainExecutor) EstimateTopUpGas(ctx context.Context, owner common.Address, req TopUpRequest, budget uint64) (uint64, error) {
	data, err := chainpkg.EncodeTopUp(req.BatchID, req.AmountPerChunk)
	if err != nil {
		return 0, err
	}
	return e.estimatePostageGas(ctx, owner, data, budget, "topUp")
}

type batchExpectation struct {
	owner       common.Address
	depth       uint8
	bucketDepth uint8
	immutable   bool
}

type operationExpectation struct {
	kind     string
	step     string
	to       common.Address
	calldata []byte
	batch    *batchExpectation
}

// ExecuteApprove durably executes an approve step for kind buy or topup.
type ChainFence func(context.Context) error

// ExecuteApproveExact resumes one already-reserved approve operation. It never
// acquires or creates a different row.
func (e *ChainExecutor) ExecuteApproveExact(ctx context.Context, operationID, registryID int64, kind string, req ApproveRequest, fence ChainFence) (ChainOperation, error) {
	if kind != ChainOperationKindBuy && kind != ChainOperationKindTopUp {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	data, err := chainpkg.EncodeApprove(req.Spender, req.Amount)
	if err != nil {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	exp := operationExpectation{kind: kind, step: ChainOperationStepApprove, to: e.bzzToken, calldata: data}
	op, _, err := e.executeExact(ctx, operationID, registryID, exp, fence, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.Approve(req)
	})
	return op, err
}

// ExecuteCreateBatchExact resumes one already-reserved createBatch operation.
func (e *ChainExecutor) ExecuteCreateBatchExact(ctx context.Context, operationID, registryID int64, req CreateBatchRequest) (ChainOperation, *chainpkg.BatchCreated, error) {
	data, err := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
	if err != nil {
		return ChainOperation{}, nil, ErrChainOperationInvalid
	}
	exp := operationExpectation{
		kind: ChainOperationKindBuy, step: ChainOperationStepCreate, to: e.postageContract, calldata: data,
		batch: &batchExpectation{owner: req.Owner, depth: req.Depth, bucketDepth: req.BucketDepth, immutable: req.Immutable},
	}
	return e.executeExact(ctx, operationID, registryID, exp, nil, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.CreateBatch(req)
	})
}

// ExecuteTopUpExact resumes one already-reserved topUp operation.
func (e *ChainExecutor) ExecuteTopUpExact(ctx context.Context, operationID, registryID int64, req TopUpRequest) (ChainOperation, error) {
	data, err := chainpkg.EncodeTopUp(req.BatchID, req.AmountPerChunk)
	if err != nil {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	exp := operationExpectation{kind: ChainOperationKindTopUp, step: ChainOperationStepTopUp, to: e.postageContract, calldata: data}
	op, _, err := e.executeExact(ctx, operationID, registryID, exp, nil, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.TopUp(req)
	})
	return op, err
}

func (e *ChainExecutor) ExecuteApprove(ctx context.Context, registryID int64, kind string, req ApproveRequest) (ChainOperation, error) {
	return e.executeApprove(ctx, registryID, kind, req, nil)
}

func (e *ChainExecutor) ExecuteApproveFenced(ctx context.Context, registryID int64, kind string, req ApproveRequest, fence ChainFence) (ChainOperation, error) {
	return e.executeApprove(ctx, registryID, kind, req, fence)
}

func (e *ChainExecutor) executeApprove(ctx context.Context, registryID int64, kind string, req ApproveRequest, fence ChainFence) (ChainOperation, error) {
	if kind != ChainOperationKindBuy && kind != ChainOperationKindTopUp {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	data, err := chainpkg.EncodeApprove(req.Spender, req.Amount)
	if err != nil {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	exp := operationExpectation{
		kind:     kind,
		step:     ChainOperationStepApprove,
		to:       e.bzzToken,
		calldata: data,
	}
	op, _, err := e.execute(ctx, registryID, exp, fence, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.Approve(req)
	})
	return op, err
}

// ExecuteCreateBatch durably executes the createBatch step. A successful
// receipt is returned only after the exact BatchCreated event is verified.
func (e *ChainExecutor) ExecuteCreateBatch(ctx context.Context, registryID int64, req CreateBatchRequest) (ChainOperation, *chainpkg.BatchCreated, error) {
	return e.executeCreateBatch(ctx, registryID, req, nil)
}

func (e *ChainExecutor) ExecuteCreateBatchFenced(ctx context.Context, registryID int64, req CreateBatchRequest, fence ChainFence) (ChainOperation, *chainpkg.BatchCreated, error) {
	return e.executeCreateBatch(ctx, registryID, req, fence)
}

func (e *ChainExecutor) executeCreateBatch(ctx context.Context, registryID int64, req CreateBatchRequest, fence ChainFence) (ChainOperation, *chainpkg.BatchCreated, error) {
	data, err := chainpkg.EncodeCreateBatch(req.Owner, req.InitialBalance, req.Depth, req.BucketDepth, req.BatchNonce, req.Immutable)
	if err != nil {
		return ChainOperation{}, nil, ErrChainOperationInvalid
	}
	exp := operationExpectation{
		kind:     ChainOperationKindBuy,
		step:     ChainOperationStepCreate,
		to:       e.postageContract,
		calldata: data,
		batch: &batchExpectation{
			owner:       req.Owner,
			depth:       req.Depth,
			bucketDepth: req.BucketDepth,
			immutable:   req.Immutable,
		},
	}
	return e.execute(ctx, registryID, exp, fence, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.CreateBatch(req)
	})
}

// ExecuteTopUp durably executes the topUp step.
func (e *ChainExecutor) ExecuteTopUp(ctx context.Context, registryID int64, req TopUpRequest) (ChainOperation, error) {
	data, err := chainpkg.EncodeTopUp(req.BatchID, req.AmountPerChunk)
	if err != nil {
		return ChainOperation{}, ErrChainOperationInvalid
	}
	exp := operationExpectation{
		kind:     ChainOperationKindTopUp,
		step:     ChainOperationStepTopUp,
		to:       e.postageContract,
		calldata: data,
	}
	op, _, err := e.execute(ctx, registryID, exp, nil, func(nonce uint64, key []byte) (SignedTransaction, error) {
		req.Nonce = nonce
		req.PrivateKey = key
		return e.transactions.TopUp(req)
	})
	return op, err
}

func (e *ChainExecutor) execute(ctx context.Context, registryID int64, exp operationExpectation, fence ChainFence, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, *chainpkg.BatchCreated, error) {
	op, err := e.acquire(ctx, registryID, exp.kind, exp.step)
	if err != nil {
		return ChainOperation{}, nil, storeBoundaryError(ctx, err, ErrChainExecutorFailed)
	}
	return e.executeOperation(ctx, op, exp, fence, build)
}

func (e *ChainExecutor) executeExact(ctx context.Context, operationID, registryID int64, exp operationExpectation, fence ChainFence, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, *chainpkg.BatchCreated, error) {
	if operationID <= 0 || registryID <= 0 {
		return ChainOperation{}, nil, ErrChainOperationInvalid
	}
	op, err := e.store.GetChainOperation(ctx, operationID)
	if err != nil {
		return ChainOperation{}, nil, storeBoundaryError(ctx, err, ErrChainExecutorFailed)
	}
	if op.RegistryID != registryID || op.Kind != exp.kind || op.Step != exp.step {
		return ChainOperation{}, nil, ErrChainOperationInvalid
	}
	return e.executeOperation(ctx, op, exp, fence, build)
}

func (e *ChainExecutor) executeOperation(ctx context.Context, op ChainOperation, exp operationExpectation, fence ChainFence, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, *chainpkg.BatchCreated, error) {
	var err error
	const maxConvergenceSteps = 8
	for stride := 0; stride < maxConvergenceSteps; stride++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return op, nil, ctxErr
		}
		if fence != nil {
			if err := fence(ctx); err != nil {
				return op, nil, err
			}
		}
		switch op.Status {
		case ChainOperationStatusConfirmed:
			if err := e.verifyPersistedTransaction(ctx, op, exp); err != nil {
				return op, nil, err
			}
			if exp.batch != nil {
				created, err := replayBatchCreated(op, exp.batch)
				return op, created, err
			}
			return op, nil, nil
		case ChainOperationStatusFailed:
			if err := e.verifyPersistedTransaction(ctx, op, exp); err != nil {
				return op, nil, err
			}
			if op.ReceiptStatus != nil && *op.ReceiptStatus == 0 {
				return op, nil, ErrChainTransactionReverted
			}
			return op, nil, ErrChainOperationTerminal
		case ChainOperationStatusReserved:
			op, err = e.sign(ctx, op, exp, build)
			if err != nil {
				return op, nil, err
			}
			// A concurrent signer may have advanced the row while this caller
			// waited; re-enter the single convergence path for its new status.
			continue
		case ChainOperationStatusSigned, ChainOperationStatusBroadcast:
			if err := e.verifyPersistedTransaction(ctx, op, exp); err != nil {
				return op, nil, err
			}
		default:
			return op, nil, ErrChainOperationTransition
		}

		// A broadcast row already contains the exact transaction accepted by
		// the network. Reconciliation checks its receipt directly; it never
		// broadcasts a replacement (or even needlessly rebroadcasts the same
		// bytes).
		if op.Status == ChainOperationStatusSigned {
			if fence != nil {
				if err := fence(ctx); err != nil {
					return op, nil, err
				}
			}
			if err := e.broadcast(ctx, op); err != nil {
				return op, nil, err
			}
			marked, err := e.store.MarkChainOperationBroadcast(ctx, op.ID)
			if err != nil {
				if bounded, ok := contextBoundaryError(ctx, err); ok {
					return op, nil, bounded
				}
				next, reloadErr := e.reloadChainOperation(ctx, op.ID)
				if reloadErr != nil {
					return op, nil, storeBoundaryError(ctx, reloadErr, ErrChainExecutorFailed)
				}
				op = next
				continue
			}
			op = marked
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return op, nil, ctxErr
		}
		if op.Status != ChainOperationStatusBroadcast || op.TransactionHash == nil {
			return op, nil, ErrChainOperationTransition
		}

		receipt, err := e.fetchReceipt(ctx, common.HexToHash(*op.TransactionHash))
		if err != nil {
			// Pending/timeout and transport errors leave the row broadcast so
			// the identical transaction can be checked again on the next
			// attempt.
			return op, nil, err
		}
		created, err := e.verifyReceipt(ctx, op, receipt, exp.batch)
		if err != nil {
			return op, nil, err
		}
		data, err := encodeChainReceiptData(receipt, created)
		if err != nil {
			return op, nil, ErrChainExecutorFailed
		}

		receiptStatus := 1
		reason := ""
		if receipt.Status == ReceiptReverted {
			receiptStatus = 0
			reason = chainTransactionRevertedReason
		}
		completed, err := e.store.CompleteChainOperation(ctx, op.ID, receiptStatus, int64(receipt.BlockNumber), data, reason)
		if err != nil {
			if bounded, ok := contextBoundaryError(ctx, err); ok {
				return op, nil, bounded
			}
			next, reloadErr := e.reloadChainOperation(ctx, op.ID)
			if reloadErr != nil {
				return op, nil, storeBoundaryError(ctx, reloadErr, ErrChainExecutorFailed)
			}
			op = next
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return completed, nil, ctxErr
		}
		if receipt.Status == ReceiptReverted {
			return completed, nil, ErrChainTransactionReverted
		}
		return completed, created, nil
	}
	return op, nil, ErrChainOperationTransition
}

func (e *ChainExecutor) reloadChainOperation(ctx context.Context, id int64) (ChainOperation, error) {
	return e.store.GetChainOperation(ctx, id)
}

func (e *ChainExecutor) acquire(ctx context.Context, registryID int64, kind, step string) (ChainOperation, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ChainOperation{}, ctxErr
	}
	op, found, err := e.store.ActiveChainOperation(ctx, registryID)
	if err != nil {
		return ChainOperation{}, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ChainOperation{}, ctxErr
	}
	if found {
		if op.Kind != kind || op.Step != step {
			return op, ErrChainOperationActive
		}
		return op, nil
	}

	// A confirmed row for the immediately preceding identical step is a
	// completion replay. A failed row is also normally a replay, except when
	// the registry is back in buying: that state is entered only by the
	// explicit lifecycle retry path after a confirmed terminal failure. In
	// that case retain the failed row as history and reserve a new operation;
	// an active row was checked above, so an uncertain/pending transaction can
	// never be duplicated.
	latest, ok, err := e.store.LatestChainOperation(ctx, registryID)
	if err != nil {
		return ChainOperation{}, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ChainOperation{}, ctxErr
	}
	if ok && latest.Kind == kind && latest.Step == step {
		if latest.Status == ChainOperationStatusConfirmed {
			return latest, nil
		}
		if latest.Status == ChainOperationStatusFailed {
			reg, err := e.store.FindRegistryByID(ctx, registryID)
			if err != nil {
				return ChainOperation{}, err
			}
			if reg.ProvisioningState != LifecycleStateBuying {
				return latest, nil
			}
		}
	}

	op, err = e.store.ReserveChainOperation(ctx, registryID, kind, step)
	if err == nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return op, ctxErr
		}
		return op, nil
	}
	if bounded, contextErr := contextBoundaryError(ctx, err); contextErr {
		return ChainOperation{}, bounded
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
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ChainOperation{}, ctxErr
	}
	if found && op.Kind == kind && op.Step == step {
		return op, nil
	}
	return op, ErrChainOperationActive
}

func (e *ChainExecutor) sign(ctx context.Context, op ChainOperation, exp operationExpectation, build func(uint64, []byte) (SignedTransaction, error)) (ChainOperation, error) {
	registry, err := e.store.FindRegistryByID(ctx, op.RegistryID)
	if err != nil {
		return op, lookupBoundaryError(ctx, err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return op, ctxErr
	}
	if !common.IsHexAddress(registry.FeedOwnerAddress) {
		return op, ErrChainTransactionInvalid
	}
	owner := common.HexToAddress(registry.FeedOwnerAddress)

	var signedOp ChainOperation
	var signerErr error
	var storeErr error
	err = e.keys.WithDecryptedFeedKey(ctx, op.RegistryID, func(key []byte) error {
		signer, err := signerAddress(key)
		if err != nil {
			signerErr = ErrChainSignerFailed
			return signerErr
		}
		if signer != owner {
			signerErr = ErrChainSignerFailed
			return signerErr
		}
		updated, err := e.store.SignReservedChainOperation(ctx, op.ID, func(nonce uint64) ([]byte, string, error) {
			signed, err := build(nonce, key)
			if err != nil {
				signerErr = err
				return nil, "", err
			}
			if err := e.verifySignedTransaction(signed, nonce, exp, owner); err != nil {
				signerErr = err
				return nil, "", err
			}
			return signed.Raw, signed.Hash.Hex(), nil
		})
		if err != nil {
			if signerErr == nil {
				storeErr = err
			}
			return err
		}
		signedOp = updated
		return nil
	})
	if err != nil {
		if bounded, ok := contextBoundaryError(ctx, err); ok {
			return op, bounded
		}
		if signerErr != nil {
			return op, signerBoundaryError(ctx, signerErr)
		}
		if storeErr != nil {
			if errors.Is(storeErr, ErrChainOperationTransition) || errors.Is(storeErr, ErrChainOperationTerminal) {
				// A concurrent worker signed, advanced, or completed the same
				// reserved row while this one was waiting on the writer lock.
				// Continue from the durable state rather than attempting a second
				// signature or surfacing a false transition.
				reloaded, rerr := e.store.GetChainOperation(ctx, op.ID)
				if rerr != nil {
					return op, storeBoundaryError(ctx, rerr, ErrChainExecutorFailed)
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					return op, ctxErr
				}
				if reloaded.Status != ChainOperationStatusReserved {
					return reloaded, nil
				}
			}
			return op, storeBoundaryError(ctx, storeErr, ErrChainExecutorFailed)
		}
		return op, signerBoundaryError(ctx, err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return signedOp, ctxErr
	}
	return signedOp, nil
}

func signerAddress(key []byte) (common.Address, error) {
	priv, err := ethcrypto.ToECDSA(key)
	if err != nil {
		return common.Address{}, ErrChainTransactionInvalid
	}
	return ethcrypto.PubkeyToAddress(priv.PublicKey), nil
}

func (e *ChainExecutor) verifySignedTransaction(signed SignedTransaction, nonce uint64, exp operationExpectation, expectedSigner common.Address) error {
	tx, err := e.parseTransaction(signed.Raw, nonce, exp, expectedSigner)
	if err != nil {
		return err
	}
	if signed.Hash != tx.Hash() {
		return ErrChainTransactionInvalid
	}
	if signed.Nonce != nonce {
		return ErrChainTransactionInvalid
	}
	if tx.To() == nil || signed.To != *tx.To() {
		return ErrChainTransactionInvalid
	}
	if signed.Value != nil && signed.Value.Sign() != 0 {
		return ErrChainTransactionInvalid
	}
	return nil
}

func (e *ChainExecutor) parseTransaction(raw []byte, nonce uint64, exp operationExpectation, signer common.Address) (*types.Transaction, error) {
	if len(raw) == 0 || len(raw) > maxChainTransactionBytes {
		return nil, ErrChainTransactionInvalid
	}
	var tx types.Transaction
	if err := tx.UnmarshalBinary(raw); err != nil {
		return nil, ErrChainTransactionInvalid
	}
	canonical, err := tx.MarshalBinary()
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, ErrChainTransactionInvalid
	}
	if tx.Nonce() != nonce {
		return nil, ErrChainTransactionInvalid
	}
	if tx.ChainId() == nil || !tx.ChainId().IsUint64() || tx.ChainId().Uint64() != e.chainID {
		return nil, ErrChainTransactionInvalid
	}
	if tx.To() == nil || *tx.To() != exp.to {
		return nil, ErrChainTransactionInvalid
	}
	if tx.Value().Sign() != 0 {
		return nil, ErrChainTransactionInvalid
	}
	if !bytes.Equal(tx.Data(), exp.calldata) {
		return nil, ErrChainTransactionInvalid
	}
	recovered, err := types.Sender(types.LatestSignerForChainID(tx.ChainId()), &tx)
	if err != nil || recovered != signer {
		return nil, ErrChainTransactionInvalid
	}
	return &tx, nil
}

func (e *ChainExecutor) verifyPersistedTransaction(ctx context.Context, op ChainOperation, exp operationExpectation) error {
	if op.Nonce == nil || *op.Nonce < 0 || op.TransactionHash == nil || !common.IsHexHash(*op.TransactionHash) {
		return ErrChainTransactionInvalid
	}
	registry, err := e.store.FindRegistryByID(ctx, op.RegistryID)
	if err != nil {
		return lookupBoundaryError(ctx, err)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if !common.IsHexAddress(registry.FeedOwnerAddress) {
		return ErrChainTransactionInvalid
	}
	tx, err := e.parseTransaction(op.RawTransaction, uint64(*op.Nonce), exp, common.HexToAddress(registry.FeedOwnerAddress))
	if err != nil {
		return err
	}
	if tx.Hash() != common.HexToHash(*op.TransactionHash) {
		return ErrChainTransactionInvalid
	}
	return nil
}

func (e *ChainExecutor) broadcast(ctx context.Context, op ChainOperation) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if len(op.RawTransaction) == 0 || op.TransactionHash == nil || !common.IsHexHash(*op.TransactionHash) {
		return ErrChainTransactionInvalid
	}
	err := e.network.Broadcast(ctx, op.RawTransaction)
	if err == nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return nil
	}
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	if !isIdempotentBroadcast(err) {
		return broadcastBoundaryError(ctx, err)
	}

	// An RPC phrase alone is not proof. Only advance when a bounded
	// transaction-by-hash lookup returns the exact locally computed hash.
	known, lookupErr := e.network.TransactionByHash(ctx, common.HexToHash(*op.TransactionHash))
	if lookupErr != nil {
		return transactionLookupBoundaryError(ctx, lookupErr)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if !known {
		return ErrChainBroadcastUnconfirmed
	}
	return nil
}

func isIdempotentBroadcast(err error) bool {
	return errors.Is(err, ErrChainBroadcastKnown) ||
		errors.Is(err, ErrChainBroadcastUnderpriced) ||
		errors.Is(err, chainpkg.ErrTransactionAlreadyKnown) ||
		errors.Is(err, chainpkg.ErrTransactionReplacementUnderpriced) ||
		errors.Is(err, chainpkg.ErrTransactionNonceTooLow)
}

func (e *ChainExecutor) fetchReceipt(ctx context.Context, hash common.Hash) (ReceiptState, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ReceiptState{}, ctxErr
	}
	receipt, err := e.network.Receipt(ctx, hash)
	if err == nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ReceiptState{}, ctxErr
		}
		return receipt, nil
	}
	return ReceiptState{}, receiptLookupBoundaryError(ctx, err)
}

func contextBoundaryError(ctx context.Context, err error) (error, bool) {
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr, true
		}
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled, true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded, true
	}
	return nil, false
}

func signerBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	if errors.Is(err, ErrChainTransactionInvalid) {
		return ErrChainTransactionInvalid
	}
	return ErrChainSignerFailed
}

func lookupBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	return ErrChainLookupFailed
}

func broadcastBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	return ErrChainBroadcastFailed
}

func transactionLookupBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	return ErrChainBroadcastUnconfirmed
}

func receiptLookupBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	if errors.Is(err, chainpkg.ErrReceiptTimeout) {
		return ErrChainTransactionPending
	}
	return ErrChainReceiptFailed
}

func storeBoundaryError(ctx context.Context, err, fallback error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	switch {
	case errors.Is(err, ErrChainOperationInvalid):
		return ErrChainOperationInvalid
	case errors.Is(err, ErrChainOperationActive):
		return ErrChainOperationActive
	case errors.Is(err, ErrChainOperationNotFound):
		return ErrChainOperationNotFound
	case errors.Is(err, ErrChainOperationTransition):
		return ErrChainOperationTransition
	case errors.Is(err, ErrChainOperationTerminal):
		return ErrChainOperationTerminal
	case errors.Is(err, ErrChainOperationReceiptConflict):
		return ErrChainOperationReceiptConflict
	default:
		return fallback
	}
}

func (e *ChainExecutor) verifyReceipt(ctx context.Context, op ChainOperation, receipt ReceiptState, expect *batchExpectation) (*chainpkg.BatchCreated, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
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
			return nil, ErrChainEventFailed
		}
		if err := e.verifyBatchLogBinding(receipt); err != nil {
			return nil, err
		}
		expected := chainpkg.BatchCreatedExpectation{
			Owner:       expect.owner,
			Depth:       expect.depth,
			BucketDepth: expect.bucketDepth,
			Immutable:   expect.immutable,
		}
		created, err := e.batchCreated.DecodeBatchCreated(receipt.Logs, expected)
		if err != nil {
			return nil, decoderBoundaryError(ctx, err)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if created.BatchID == ([32]byte{}) ||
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

func decoderBoundaryError(ctx context.Context, err error) error {
	if bounded, ok := contextBoundaryError(ctx, err); ok {
		return bounded
	}
	switch {
	case errors.Is(err, chainpkg.ErrBatchCreatedMismatch):
		return chainpkg.ErrBatchCreatedMismatch
	case errors.Is(err, chainpkg.ErrBatchCreatedNotFound):
		return chainpkg.ErrBatchCreatedNotFound
	case errors.Is(err, chainpkg.ErrBatchCreatedDecode):
		return chainpkg.ErrBatchCreatedDecode
	default:
		return ErrChainEventFailed
	}
}

func (e *ChainExecutor) verifyBatchLogBinding(receipt ReceiptState) error {
	found := false
	for _, log := range receipt.Logs {
		if log.Address != e.postageContract {
			continue
		}
		if log.Removed || log.TxHash != receipt.TxHash || log.BlockNumber != receipt.BlockNumber {
			return ErrChainBatchEventMismatch
		}
		found = true
	}
	if !found {
		return ErrChainBatchEventMismatch
	}
	return nil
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
func replayBatchCreated(op ChainOperation, expect *batchExpectation) (*chainpkg.BatchCreated, error) {
	if op.Step != ChainOperationStepCreate || expect == nil || len(op.ReceiptData) == 0 {
		return nil, ErrChainReceiptMismatch
	}
	var record chainReceiptRecord
	if err := json.Unmarshal(op.ReceiptData, &record); err != nil {
		return nil, ErrChainReceiptMismatch
	}
	if record.Status != int(ReceiptSuccess) || record.Batch == nil {
		return nil, ErrChainReceiptMismatch
	}
	if op.ReceiptStatus != nil && *op.ReceiptStatus != record.Status {
		return nil, ErrChainReceiptMismatch
	}
	if op.ReceiptBlockNumber != nil && uint64(*op.ReceiptBlockNumber) != record.BlockNumber {
		return nil, ErrChainReceiptMismatch
	}
	if !common.IsHexAddress(record.Batch.Owner) || !common.IsHexHash(record.Batch.BatchID) {
		return nil, ErrChainReceiptMismatch
	}
	batchID := common.HexToHash(record.Batch.BatchID)
	if batchID == (common.Hash{}) {
		return nil, ErrChainReceiptMismatch
	}
	created := &chainpkg.BatchCreated{
		BatchID:     [32]byte(batchID),
		Owner:       common.HexToAddress(record.Batch.Owner),
		Depth:       record.Batch.Depth,
		BucketDepth: record.Batch.BucketDepth,
		Immutable:   record.Batch.Immutable,
	}
	if created.Owner != expect.owner || created.Depth != expect.depth ||
		created.BucketDepth != expect.bucketDepth || created.Immutable != expect.immutable {
		return nil, ErrChainBatchEventMismatch
	}
	return created, nil
}

// ConfirmedPurchase returns the already-verified batch produced by the
// registry's latest confirmed buy/create step. It performs no network access:
// the batch identity comes from the receipt record persisted atomically with
// the create completion, so a lifecycle worker that crashed before committing
// the local batch can resume without signing or broadcasting again.
func (e *ChainExecutor) ConfirmedPurchase(ctx context.Context, registryID int64) (*chainpkg.BatchCreated, bool, error) {
	op, found, err := e.store.LatestChainOperation(ctx, registryID)
	if err != nil {
		return nil, false, err
	}
	if !found || op.Kind != ChainOperationKindBuy || op.Step != ChainOperationStepCreate ||
		op.Status != ChainOperationStatusConfirmed || len(op.ReceiptData) == 0 {
		return nil, false, nil
	}
	var record chainReceiptRecord
	if err := json.Unmarshal(op.ReceiptData, &record); err != nil || record.Batch == nil {
		return nil, false, ErrChainReceiptMismatch
	}
	registry, err := e.store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return nil, false, err
	}
	if !common.IsHexAddress(registry.FeedOwnerAddress) {
		return nil, false, ErrChainReceiptMismatch
	}
	expect := &batchExpectation{
		owner:       common.HexToAddress(registry.FeedOwnerAddress),
		depth:       record.Batch.Depth,
		bucketDepth: record.Batch.BucketDepth,
		immutable:   record.Batch.Immutable,
	}
	created, err := replayBatchCreated(op, expect)
	if err != nil {
		return nil, false, err
	}
	return created, true, nil
}

// PersistedApproveRequest is the exact signed approve parameters recovered
// from the chain ledger so a retry after a crash cannot re-quote the amount.
type PersistedApproveRequest struct {
	Spender   common.Address
	Amount    *big.Int
	GasLimit  uint64
	GasFeeCap *big.Int
	GasTipCap *big.Int
	Status    string
}

func (e *ChainExecutor) PersistedApprove(ctx context.Context, registryID int64) (*PersistedApproveRequest, bool, error) {
	op, found, err := e.store.LatestChainOperationForStep(ctx, registryID, ChainOperationKindBuy, ChainOperationStepApprove)
	if err != nil || !found || op.Kind != ChainOperationKindBuy || op.Step != ChainOperationStepApprove || len(op.RawTransaction) == 0 {
		return nil, false, err
	}
	tx := new(types.Transaction)
	if err := tx.UnmarshalBinary(op.RawTransaction); err != nil {
		return nil, false, ErrChainTransactionInvalid
	}
	spender, amount, err := chainpkg.DecodeApprove(tx.Data())
	if err != nil {
		return nil, false, ErrChainTransactionInvalid
	}
	feeCap, tipCap := tx.GasFeeCap(), tx.GasTipCap()
	if feeCap == nil || tipCap == nil || feeCap.Sign() <= 0 || tipCap.Sign() <= 0 || tx.Gas() == 0 {
		return nil, false, ErrChainTransactionInvalid
	}
	return &PersistedApproveRequest{
		Spender: spender, Amount: amount, GasLimit: tx.Gas(),
		GasFeeCap: feeCap, GasTipCap: tipCap, Status: op.Status,
	}, true, nil
}

// PersistedCreateRequest is the exact signed createBatch parameters recovered
// from the chain ledger.
type PersistedCreateRequest struct {
	Request CreateBatchRequest
	Status  string
}

func (e *ChainExecutor) PersistedCreate(ctx context.Context, registryID int64) (*PersistedCreateRequest, bool, error) {
	op, found, err := e.store.LatestChainOperationForStep(ctx, registryID, ChainOperationKindBuy, ChainOperationStepCreate)
	if err != nil || !found || op.Kind != ChainOperationKindBuy || op.Step != ChainOperationStepCreate || len(op.RawTransaction) == 0 {
		return nil, false, err
	}
	tx := new(types.Transaction)
	if err := tx.UnmarshalBinary(op.RawTransaction); err != nil {
		return nil, false, ErrChainTransactionInvalid
	}
	owner, initial, depth, bucket, nonce, immutable, err := chainpkg.DecodeCreateBatch(tx.Data())
	if err != nil {
		return nil, false, ErrChainTransactionInvalid
	}
	feeCap, tipCap := tx.GasFeeCap(), tx.GasTipCap()
	if feeCap == nil || tipCap == nil || feeCap.Sign() <= 0 || tipCap.Sign() <= 0 || tx.Gas() == 0 {
		return nil, false, ErrChainTransactionInvalid
	}
	return &PersistedCreateRequest{
		Request: CreateBatchRequest{
			Owner: owner, InitialBalance: initial, Depth: depth, BucketDepth: bucket,
			BatchNonce: nonce, Immutable: immutable, GasLimit: tx.Gas(),
			GasFeeCap: feeCap, GasTipCap: tipCap,
		},
		Status: op.Status,
	}, true, nil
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
