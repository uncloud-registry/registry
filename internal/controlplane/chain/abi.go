package chain

import (
	"bytes"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"

	incentivesabi "github.com/ethersphere/go-storage-incentives-abi/abi"
	"github.com/ethersphere/go-sw3-abi/sw3abi"
)

// postageABI is the pinned PostageStamp ABI from the incentives module Bee
// v2.8.2 uses. The Testnet and Mainnet ABI strings are byte-identical, so one
// parsed value serves every network; only addresses differ.
var postageABI = mustParseABI(incentivesabi.TestnetPostageStampABI)

// erc20ABI is the pinned ERC-20 ABI Bee v2.8.2 packs balanceOf/approve with.
var erc20ABI = mustParseABI(sw3abi.ERC20ABIv0_6_9)

func mustParseABI(jsonABI string) abi.ABI {
	parsed, err := abi.JSON(strings.NewReader(jsonABI))
	if err != nil {
		panic("chain: pinned ABI is invalid: " + err.Error())
	}
	return parsed
}

// EncodeBalanceOf returns ERC-20 balanceOf(account) calldata.
func EncodeBalanceOf(account common.Address) ([]byte, error) {
	return erc20ABI.Pack("balanceOf", account)
}

// EncodeApprove returns ERC-20 approve(spender, amount) calldata.
func EncodeApprove(spender common.Address, amount *big.Int) ([]byte, error) {
	if amount == nil || amount.Sign() < 0 {
		return nil, errInvalidAmount
	}
	return erc20ABI.Pack("approve", spender, amount)
}

// EncodeCreateBatch returns PostageStamp
// createBatch(owner, initialBalance, depth, bucketDepth, nonce, immutable)
// calldata using the pinned ABI tuple layout.
func EncodeCreateBatch(owner common.Address, initialBalance *big.Int, depth, bucketDepth uint8, nonce [32]byte, immutable bool) ([]byte, error) {
	if initialBalance == nil || initialBalance.Sign() <= 0 {
		return nil, errInvalidAmount
	}
	return postageABI.Pack("createBatch", owner, initialBalance, depth, bucketDepth, nonce, immutable)
}

// EncodeTopUp returns PostageStamp topUp(batchID, amountPerChunk) calldata.
func EncodeTopUp(batchID [32]byte, amountPerChunk *big.Int) ([]byte, error) {
	if amountPerChunk == nil || amountPerChunk.Sign() <= 0 {
		return nil, errInvalidAmount
	}
	return postageABI.Pack("topUp", common.BytesToHash(batchID[:]), amountPerChunk)
}

// DecodeApprove returns the spender and amount of an approve call, rejecting
// calldata that is not exactly one canonical approve invocation.
func DecodeApprove(data []byte) (common.Address, *big.Int, error) {
	const approveCalldataLen = 4 + 32*2
	method := erc20ABI.Methods["approve"]
	if len(data) != approveCalldataLen || !bytes.Equal(data[:4], method.ID) {
		return common.Address{}, nil, errInvalidAmount
	}
	values, err := method.Inputs.Unpack(data[4:])
	if err != nil || len(values) != 2 {
		return common.Address{}, nil, errInvalidAmount
	}
	spender, ok := values[0].(common.Address)
	if !ok {
		return common.Address{}, nil, errInvalidAmount
	}
	amount, ok := values[1].(*big.Int)
	if !ok || amount.Sign() < 0 {
		return common.Address{}, nil, errInvalidAmount
	}
	return spender, amount, nil
}

// DecodeCreateBatch returns the createBatch parameters of persisted calldata.
func DecodeCreateBatch(data []byte) (common.Address, *big.Int, uint8, uint8, [32]byte, bool, error) {
	var nonce [32]byte
	const createBatchCalldataLen = 4 + 32*6
	method := postageABI.Methods["createBatch"]
	if len(data) != createBatchCalldataLen || !bytes.Equal(data[:4], method.ID) {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	values, err := method.Inputs.Unpack(data[4:])
	if err != nil || len(values) != 6 {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	owner, ok := values[0].(common.Address)
	if !ok {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	initial, ok := values[1].(*big.Int)
	if !ok || initial.Sign() <= 0 {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	depth, ok := values[2].(uint8)
	if !ok {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	bucket, ok := values[3].(uint8)
	if !ok {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	n, ok := values[4].([32]byte)
	if !ok {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	immutable, ok := values[5].(bool)
	if !ok {
		return common.Address{}, nil, 0, 0, nonce, false, errInvalidAmount
	}
	return owner, initial, depth, bucket, n, immutable, nil
}
