// Package chain is the control plane's read path to the postage and ERC-20
// contracts. It implements FundingReader and PostageReader over a bounded,
// cancellable HTTP JSON-RPC client, and exposes the pinned postage ABI codec
// (addresses, tuple layouts, and method selectors) that the transaction
// construction task reuses.
//
// The package never dials at construction time, never signs, never broadcasts,
// and never spends. Public errors are fixed sentinels carrying no URL, request
// body, response body, calldata, or credential material. Nothing here imports
// Bee's node transaction service.
package chain

import (
	"context"
	"math/big"
	"net/url"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// BucketDepth is Bee v2.8.2's fixed postage bucket depth. It is pinned here so
// callers building createBatch calldata use the same constant Bee does.
const BucketDepth uint8 = 16

// Config is the fully validated postage-chain configuration. It is safe for the
// client to trust after Validate.
type Config struct {
	// ChainID is the EIP-155 chain id the RPC endpoint must report.
	ChainID uint64
	// Name is the operator-facing network name (for example "sepolia").
	Name string
	// RPCURL is the JSON-RPC endpoint. It is never logged.
	RPCURL *url.URL
	// BZZToken is the ERC-20 BZZ/sBZZ token contract.
	BZZToken common.Address
	// PostageContract is the PostageStamp contract.
	PostageContract common.Address
	// ExplorerURL is the block explorer origin for operator links.
	ExplorerURL *url.URL
	// NativeSymbol is the gas-token symbol (for example "xDAI").
	NativeSymbol string
	// BlockTime is the expected seconds per block.
	BlockTime time.Duration
	// QuoteTTL bounds how long a funding quote stays valid.
	QuoteTTL time.Duration
	// GasMarginBPS is the gas-estimate safety margin in basis points (1..10000).
	GasMarginBPS uint32
	// ReceiptTimeout bounds how long the client waits for a transaction receipt.
	ReceiptTimeout time.Duration
}

// FundingReader reads the native and BZZ balances of an owner address.
type FundingReader interface {
	Balances(context.Context, common.Address) (Balances, error)
}

// PostageReader reads postage economics and the state of a batch.
type PostageReader interface {
	Economics(context.Context) (Economics, error)
	Batch(context.Context, [32]byte) (BatchState, error)
}

// Balances holds a funding owner's native gas balance and BZZ token balance.
type Balances struct {
	Native *big.Int
	BZZ    *big.Int
}

// Economics is the chain state needed to price a postage batch.
type Economics struct {
	// LastPrice is the current price per chunk per block (uint64 on-chain).
	LastPrice uint64
	// MinimumValidityBlocks is the minimum batch validity in blocks.
	MinimumValidityBlocks uint64
	// Paused reports whether the postage contract is paused.
	Paused bool
	// BlockNumber is the chain head observed with this snapshot.
	BlockNumber uint64
}

// BatchState is the decoded on-chain state of a postage batch.
type BatchState struct {
	Owner                  common.Address
	Depth                  uint8
	BucketDepth            uint8
	Immutable              bool
	NormalisedBalance      *big.Int
	LastUpdatedBlockNumber *big.Int
}

// BatchCreated is a strictly decoded BatchCreated event.
type BatchCreated struct {
	BatchID           [32]byte
	TotalAmount       *big.Int
	NormalisedBalance *big.Int
	Owner             common.Address
	Depth             uint8
	BucketDepth       uint8
	Immutable         bool
}

// BatchCreatedExpectation are the request fields a decoded BatchCreated event
// must match before it is trusted.
type BatchCreatedExpectation struct {
	Owner       common.Address
	Depth       uint8
	BucketDepth uint8
	Immutable   bool
}

// ReceiptStatus classifies a transaction receipt observed on chain.
type ReceiptStatus uint8

const (
	// ReceiptPending means no receipt is available yet.
	ReceiptPending ReceiptStatus = iota
	// ReceiptSuccess means the transaction was mined successfully.
	ReceiptSuccess
	// ReceiptReverted means the transaction was mined but reverted.
	ReceiptReverted
)

// ReceiptState is a bounded view of a transaction receipt. Logs are populated
// only for a successful receipt.
type ReceiptState struct {
	Status      ReceiptStatus
	TxHash      common.Hash
	BlockNumber uint64
	Logs        []types.Log
}
