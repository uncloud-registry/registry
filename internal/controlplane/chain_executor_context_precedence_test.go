package controlplane

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/uncloud-registry/registry/internal/controlplane/chain"
)

func TestChainExecutorJoinedContextPrecedesBoundaryOwnedSentinels(t *testing.T) {
	boundaryCases := []struct {
		name     string
		err      error
		mapError func(error) error
	}{
		{name: "sign transaction invalid", err: ErrChainTransactionInvalid, mapError: func(err error) error { return signerBoundaryError(context.Background(), err) }},
		{name: "sign signer failed", err: ErrChainSignerFailed, mapError: func(err error) error { return signerBoundaryError(context.Background(), err) }},
		{name: "lookup failed", err: ErrChainLookupFailed, mapError: func(err error) error { return lookupBoundaryError(context.Background(), err) }},
		{name: "receipt timeout", err: chain.ErrReceiptTimeout, mapError: func(err error) error { return receiptLookupBoundaryError(context.Background(), err) }},
		{name: "decoder mismatch", err: chain.ErrBatchCreatedMismatch, mapError: func(err error) error { return decoderBoundaryError(context.Background(), err) }},
		{name: "decoder not found", err: chain.ErrBatchCreatedNotFound, mapError: func(err error) error { return decoderBoundaryError(context.Background(), err) }},
		{name: "decoder decode", err: chain.ErrBatchCreatedDecode, mapError: func(err error) error { return decoderBoundaryError(context.Background(), err) }},
	}
	for _, boundary := range boundaryCases {
		for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(boundary.name+"/"+contextErr.Error(), func(t *testing.T) {
				if got := boundary.mapError(errors.Join(contextErr, boundary.err)); got != contextErr {
					t.Fatalf("got %v, want exact %v", got, contextErr)
				}
			})
		}
	}

	storeSentinels := []error{
		ErrChainOperationInvalid,
		ErrChainOperationActive,
		ErrChainOperationNotFound,
		ErrChainOperationTransition,
		ErrChainOperationTerminal,
		ErrChainOperationReceiptConflict,
	}
	for _, storeErr := range storeSentinels {
		for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run("store/"+storeErr.Error()+"/"+contextErr.Error(), func(t *testing.T) {
				if got := storeBoundaryError(context.Background(), errors.Join(contextErr, storeErr), ErrChainExecutorFailed); got != contextErr {
					t.Fatalf("got %v, want exact %v", got, contextErr)
				}
			})
		}
	}
}

func TestChainExecutorJoinedContextPrecedesIdempotentBroadcast(t *testing.T) {
	request := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(5)}
	broadcastSentinels := []error{
		ErrChainBroadcastKnown,
		ErrChainBroadcastUnderpriced,
		chain.ErrTransactionAlreadyKnown,
		chain.ErrTransactionReplacementUnderpriced,
	}
	for _, broadcastErr := range broadcastSentinels {
		for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(broadcastErr.Error()+"/"+contextErr.Error(), func(t *testing.T) {
				h := newChainExecutorHarness(t)
				h.network.broadcastErrs = []error{errors.Join(contextErr, broadcastErr)}

				op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, request)
				if err != contextErr {
					t.Fatalf("got %v, want exact %v", err, contextErr)
				}
				if h.network.transactionCalls != 0 || h.network.receiptCalls != 0 {
					t.Fatalf("context error caused subsequent chain reads: transaction=%d receipt=%d", h.network.transactionCalls, h.network.receiptCalls)
				}
				if op.Status != ChainOperationStatusSigned {
					t.Fatalf("returned status = %s, want signed", op.Status)
				}
				stored := h.activeOperation(t, h.reg.ID)
				if stored.Status != ChainOperationStatusSigned || stored.Attempts != 0 || stored.ReceiptStatus != nil {
					t.Fatalf("durable operation advanced after context error: %+v", stored)
				}
			})
		}
	}
}

func TestChainExecutorJoinedContextPrecedesSigningSentinels(t *testing.T) {
	request := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(5)}
	for _, boundary := range []string{"signer", "key"} {
		for _, ownedErr := range []error{ErrChainTransactionInvalid, ErrChainSignerFailed} {
			for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
				t.Run(boundary+"/"+ownedErr.Error()+"/"+contextErr.Error(), func(t *testing.T) {
					h := newChainExecutorHarness(t)
					joined := errors.Join(contextErr, ownedErr)
					if boundary == "signer" {
						h.txs.approveBuild = func(ApproveRequest) (SignedTransaction, error) {
							return SignedTransaction{}, joined
						}
					} else {
						h.exec.keys = failingFeedKeys{err: joined}
					}

					op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, request)
					if err != contextErr {
						t.Fatalf("got %v, want exact %v", err, contextErr)
					}
					if op.Status != ChainOperationStatusReserved {
						t.Fatalf("returned status = %s, want reserved", op.Status)
					}
					stored := h.activeOperation(t, h.reg.ID)
					if stored.Status != ChainOperationStatusReserved || stored.Nonce != nil || len(stored.RawTransaction) != 0 || stored.TransactionHash != nil {
						t.Fatalf("signing context error changed durable operation: %+v", stored)
					}
					if h.network.broadcastCalls != 0 || h.network.transactionCalls != 0 || h.network.receiptCalls != 0 {
						t.Fatalf("signing context error reached network: broadcast=%d transaction=%d receipt=%d", h.network.broadcastCalls, h.network.transactionCalls, h.network.receiptCalls)
					}
				})
			}
		}
	}
}

func TestChainExecutorJoinedContextPrecedesReceiptTimeout(t *testing.T) {
	request := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(5)}
	for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(contextErr.Error(), func(t *testing.T) {
			h := newChainExecutorHarness(t)
			h.network.receiptErr = errors.Join(contextErr, chain.ErrReceiptTimeout)

			op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, request)
			if err != contextErr {
				t.Fatalf("got %v, want exact %v", err, contextErr)
			}
			if op.Status != ChainOperationStatusBroadcast {
				t.Fatalf("returned status = %s, want broadcast", op.Status)
			}
			stored := h.activeOperation(t, h.reg.ID)
			if stored.Status != ChainOperationStatusBroadcast || stored.ReceiptStatus != nil || stored.ReceiptBlockNumber != nil {
				t.Fatalf("receipt context error produced terminal state: %+v", stored)
			}
			if h.network.broadcastCalls != 1 || h.network.receiptCalls != 1 {
				t.Fatalf("unexpected network calls: broadcast=%d receipt=%d", h.network.broadcastCalls, h.network.receiptCalls)
			}
		})
	}
}

func TestChainExecutorJoinedContextPrecedesDecoderSentinels(t *testing.T) {
	request := CreateBatchRequest{
		Owner:          common.HexToAddress("0x3333333333333333333333333333333333333333"),
		InitialBalance: bigFromInt(10),
		Depth:          20,
		BucketDepth:    16,
	}
	for _, ownedErr := range []error{chain.ErrBatchCreatedMismatch, chain.ErrBatchCreatedNotFound, chain.ErrBatchCreatedDecode} {
		for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(ownedErr.Error()+"/"+contextErr.Error(), func(t *testing.T) {
				h := newChainExecutorHarness(t)
				h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
				h.decoder.err = errors.Join(contextErr, ownedErr)

				op, _, err := h.exec.ExecuteCreateBatch(context.Background(), h.reg.ID, request)
				if err != contextErr {
					t.Fatalf("got %v, want exact %v", err, contextErr)
				}
				if op.Status != ChainOperationStatusBroadcast {
					t.Fatalf("returned status = %s, want broadcast", op.Status)
				}
				stored := h.activeOperation(t, h.reg.ID)
				if stored.Status != ChainOperationStatusBroadcast || stored.ReceiptStatus != nil || stored.ReceiptBlockNumber != nil {
					t.Fatalf("decoder context error produced terminal state: %+v", stored)
				}
			})
		}
	}
}

type joinedStoreErrorKeyProvider struct {
	key        []byte
	before     func()
	contextErr error
}

func (p joinedStoreErrorKeyProvider) WithDecryptedFeedKey(_ context.Context, _ int64, use func([]byte) error) error {
	p.before()
	err := use(append([]byte(nil), p.key...))
	if err == nil {
		return nil
	}
	return errors.Join(p.contextErr, err)
}

func TestChainExecutorJoinedContextPrecedesSignStoreConvergence(t *testing.T) {
	request := ApproveRequest{Spender: testPostageContract, Amount: bigFromInt(5)}
	for _, status := range []string{ChainOperationStatusSigned, ChainOperationStatusConfirmed} {
		for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(status+"/"+contextErr.Error(), func(t *testing.T) {
				h := newChainExecutorHarness(t)
				h.exec.keys = joinedStoreErrorKeyProvider{
					key:        h.key,
					contextErr: contextErr,
					before: func() {
						op := h.activeOperation(t, h.reg.ID)
						signed := signExecutorTransaction(t, h.key, big.NewInt(int64(testExecutorChainID)), 0, testBZZToken, new(big.Int), mustEncodeApprove(t, request.Spender, request.Amount))
						if _, err := h.store.SignReservedChainOperation(context.Background(), op.ID, func(uint64) ([]byte, string, error) {
							return signed.Raw, signed.Hash.Hex(), nil
						}); err != nil {
							t.Fatalf("seed signed operation: %v", err)
						}
						if status == ChainOperationStatusConfirmed {
							if _, err := h.store.MarkChainOperationBroadcast(context.Background(), op.ID); err != nil {
								t.Fatalf("seed broadcast operation: %v", err)
							}
							if _, err := h.store.CompleteChainOperation(context.Background(), op.ID, 1, 11, []byte(`{"status":1,"blockNumber":11}`), ""); err != nil {
								t.Fatalf("seed confirmed operation: %v", err)
							}
						}
					},
				}

				op, err := h.exec.ExecuteApprove(context.Background(), h.reg.ID, ChainOperationKindBuy, request)
				if err != contextErr {
					t.Fatalf("got %v, want exact %v", err, contextErr)
				}
				if h.network.broadcastCalls != 0 || h.network.transactionCalls != 0 || h.network.receiptCalls != 0 {
					t.Fatalf("context error entered convergence: broadcast=%d transaction=%d receipt=%d", h.network.broadcastCalls, h.network.transactionCalls, h.network.receiptCalls)
				}
				if op.Status != ChainOperationStatusReserved {
					t.Fatalf("returned snapshot = %s, want original reserved", op.Status)
				}
				stored, getErr := h.store.GetChainOperation(context.Background(), op.ID)
				if getErr != nil {
					t.Fatalf("get durable operation: %v", getErr)
				}
				if stored.Status != status {
					t.Fatalf("durable status = %s, want unchanged %s", stored.Status, status)
				}
				if status == ChainOperationStatusSigned && (stored.Attempts != 0 || stored.ReceiptStatus != nil) {
					t.Fatalf("signed operation advanced after context error: %+v", stored)
				}
			})
		}
	}
}

type cancelingBatchDecoder struct {
	cancel func()
	err    error
}

func (d cancelingBatchDecoder) DecodeBatchCreated([]types.Log, chain.BatchCreatedExpectation) (chain.BatchCreated, error) {
	d.cancel()
	return chain.BatchCreated{}, d.err
}

type triggeredContext struct {
	context.Context
	done chan struct{}
	once sync.Once
	mu   sync.Mutex
	err  error
}

func newTriggeredContext() *triggeredContext {
	return &triggeredContext{Context: context.Background(), done: make(chan struct{})}
}

func (c *triggeredContext) Done() <-chan struct{} { return c.done }

func (c *triggeredContext) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *triggeredContext) trigger(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		c.mu.Unlock()
		close(c.done)
	})
}

func TestChainExecutorCallerContextPrecedesDecoderSentinel(t *testing.T) {
	for _, contextErr := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(contextErr.Error(), func(t *testing.T) {
			h := newChainExecutorHarness(t)
			ctx := newTriggeredContext()
			h.exec.batchCreated = cancelingBatchDecoder{cancel: func() { ctx.trigger(contextErr) }, err: chain.ErrBatchCreatedMismatch}
			h.network.receiptLogs = []types.Log{{Address: testPostageContract}}
			req := CreateBatchRequest{Owner: common.HexToAddress("0x3333333333333333333333333333333333333333"), InitialBalance: bigFromInt(10), Depth: 20, BucketDepth: 16}

			_, _, err := h.exec.ExecuteCreateBatch(ctx, h.reg.ID, req)
			if err != contextErr {
				t.Fatalf("got %v, want exact %v", err, contextErr)
			}
			stored := h.activeOperation(t, h.reg.ID)
			if stored.Status != ChainOperationStatusBroadcast || stored.ReceiptStatus != nil {
				t.Fatalf("decoder context error advanced durable state: %+v", stored)
			}
		})
	}
}
