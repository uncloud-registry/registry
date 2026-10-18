package quote

import (
	"errors"
	"math/big"
	"math/bits"
	"time"

	"github.com/uncloud-registry/registry/internal/controlplane/chain"
)

// Redundancy selects the erasure-coding overhead applied to a request.
type Redundancy uint8

const (
	// RedundancyNone stores one stamped chunk per data chunk.
	RedundancyNone Redundancy = iota
	// RedundancyMedium applies Bee's full-intermediate-chunk erasure ratio.
	RedundancyMedium
)

// Request is a storage quote request.
type Request struct {
	SizeBytes    uint64
	Duration     time.Duration
	Redundancy   Redundancy
	BlockTime    time.Duration
	GasMarginBPS uint32
}

// Quote is a priced storage batch.
type Quote struct {
	Depth                  uint8
	UsableBytes            uint64
	InitialBalancePerChunk *big.Int
	TotalBZZ               *big.Int
	ApproveGas             uint64
	CreateGas              uint64
	NativeGasCost          *big.Int
	ValidUntil             time.Time
}

// GasEstimates are the supplied approve/create gas estimates and gas price.
type GasEstimates struct {
	ApproveGas uint64
	CreateGas  uint64
	GasPrice   *big.Int
}

// Fixed sentinel errors. Every failure returns one of these with no input
// values attached.
var (
	ErrInvalidSize        = errors.New("quote: size must be positive")
	ErrInvalidDuration    = errors.New("quote: duration must be positive")
	ErrInvalidBlockTime   = errors.New("quote: block time must be positive")
	ErrInvalidRedundancy  = errors.New("quote: unknown redundancy")
	ErrInvalidGasMargin   = errors.New("quote: gas margin must be in 1..10000")
	ErrInvalidPrice       = errors.New("quote: last price must be positive")
	ErrPausedEconomics    = errors.New("quote: postage economics are paused")
	ErrInvalidGasPrice    = errors.New("quote: gas price must be positive")
	ErrInvalidGasEstimate = errors.New("quote: gas estimate must be positive")
	ErrInvalidTTL         = errors.New("quote: quote TTL must be positive")
	ErrInvalidTimestamp   = errors.New("quote: timestamps are invalid")
	ErrStaleEconomics     = errors.New("quote: economics are stale")
	ErrCapacityExceeded   = errors.New("quote: request exceeds maximum supported depth")
	ErrOverflow           = errors.New("quote: arithmetic overflow")
)

// Calculate prices a storage request against an economics snapshot. It is pure:
// it performs only checked integer arithmetic, clones every big.Int input, and
// returns fresh big.Int values. Every failure is one of the fixed sentinels.
func Calculate(request Request, economics chain.Economics, gas GasEstimates, observedAt, now time.Time, quoteTTL time.Duration) (Quote, error) {
	if request.SizeBytes == 0 {
		return Quote{}, ErrInvalidSize
	}
	if request.Duration <= 0 {
		return Quote{}, ErrInvalidDuration
	}
	if request.BlockTime <= 0 {
		return Quote{}, ErrInvalidBlockTime
	}
	if request.GasMarginBPS < 1 || request.GasMarginBPS > 10000 {
		return Quote{}, ErrInvalidGasMargin
	}
	switch request.Redundancy {
	case RedundancyNone, RedundancyMedium:
	default:
		return Quote{}, ErrInvalidRedundancy
	}

	if quoteTTL <= 0 {
		return Quote{}, ErrInvalidTTL
	}
	if now.Before(observedAt) {
		return Quote{}, ErrInvalidTimestamp
	}
	validUntil := observedAt.Add(quoteTTL)
	// time.Time.Add can saturate at the representable boundary without wrapping
	// before observedAt, so require the complete requested duration to be
	// represented exactly.
	if validUntil.Before(observedAt) || validUntil.Sub(observedAt) != quoteTTL {
		return Quote{}, ErrInvalidTimestamp
	}
	if !now.Before(validUntil) {
		return Quote{}, ErrStaleEconomics
	}

	if economics.Paused {
		return Quote{}, ErrPausedEconomics
	}
	if economics.LastPrice == 0 {
		return Quote{}, ErrInvalidPrice
	}
	if gas.GasPrice == nil || gas.GasPrice.Sign() <= 0 {
		return Quote{}, ErrInvalidGasPrice
	}
	if gas.ApproveGas == 0 || gas.CreateGas == 0 {
		return Quote{}, ErrInvalidGasEstimate
	}

	dataChunks, err := dataChunksFor(request.SizeBytes)
	if err != nil {
		return Quote{}, err
	}
	required, err := requiredStampedChunks(dataChunks, request.Redundancy)
	if err != nil {
		return Quote{}, err
	}
	depth, err := depthForStampedChunks(required)
	if err != nil {
		return Quote{}, err
	}
	usable, err := usableBytesAtDepth(depth, request.Redundancy)
	if err != nil {
		return Quote{}, err
	}

	blocks, err := blocksForDuration(request.Duration, request.BlockTime)
	if err != nil {
		return Quote{}, err
	}
	perChunk, err := initialBalancePerChunk(economics, blocks)
	if err != nil {
		return Quote{}, err
	}
	total, err := totalBatchAmount(perChunk, depth)
	if err != nil {
		return Quote{}, err
	}
	native, err := nativeGasCost(gas, request.GasMarginBPS)
	if err != nil {
		return Quote{}, err
	}

	return Quote{
		Depth:                  depth,
		UsableBytes:            usable,
		InitialBalancePerChunk: new(big.Int).SetUint64(perChunk),
		TotalBZZ:               total,
		ApproveGas:             gas.ApproveGas,
		CreateGas:              gas.CreateGas,
		NativeGasCost:          native,
		ValidUntil:             validUntil,
	}, nil
}

// dataChunksFor converts a byte size to data chunks using ceiling division.
func dataChunksFor(sizeBytes uint64) (uint64, error) {
	if sizeBytes == 0 {
		return 0, ErrInvalidSize
	}
	chunks := sizeBytes / chunkPayloadBytes
	if sizeBytes%chunkPayloadBytes != 0 {
		chunks++
	}
	return chunks, nil
}

// requiredStampedChunks adjusts data chunks for the redundancy mode.
func requiredStampedChunks(dataChunks uint64, redundancy Redundancy) (uint64, error) {
	switch redundancy {
	case RedundancyNone:
		if dataChunks == 0 {
			return 0, ErrInvalidSize
		}
		return dataChunks, nil
	case RedundancyMedium:
		hi, lo := bits.Mul64(dataChunks, mediumTotalChunks)
		if hi != 0 {
			return 0, ErrOverflow
		}
		return ceilDiv(lo, mediumDataChunks), nil
	default:
		return 0, ErrInvalidRedundancy
	}
}

// depthForStampedChunks picks the smallest supported depth whose conservative
// capacity covers the required stamped chunks.
func depthForStampedChunks(required uint64) (uint8, error) {
	for depth := uint8(minSupportedDepth); depth <= uint8(maxSupportedDepth); depth++ {
		if capacityAtDepth(depth) >= required {
			return depth, nil
		}
	}
	return 0, ErrCapacityExceeded
}

// usableBytesAtDepth reports the maximum whole data-chunk capacity at depth.
func usableBytesAtDepth(depth uint8, redundancy Redundancy) (uint64, error) {
	dataCapacity := capacityAtDepth(depth)
	if redundancy == RedundancyMedium {
		scaled, err := mulChecked(dataCapacity, mediumDataChunks)
		if err != nil {
			return 0, err
		}
		dataCapacity = scaled / mediumTotalChunks
	}
	return mulChecked(dataCapacity, chunkPayloadBytes)
}

// blocksForDuration is ceil(duration/blockTime).
func blocksForDuration(duration, blockTime time.Duration) (uint64, error) {
	if duration <= 0 || blockTime <= 0 {
		return 0, ErrInvalidBlockTime
	}
	blocks := int64(duration) / int64(blockTime)
	if int64(duration)%int64(blockTime) != 0 {
		blocks++
	}
	return uint64(blocks), nil
}

// initialBalancePerChunk is LastPrice*blocks, raised to exactly
// LastPrice*MinimumValidityBlocks+1 when that is not strictly above the
// contract minimum.
func initialBalancePerChunk(economics chain.Economics, blocks uint64) (uint64, error) {
	baseHi, baseLo := bits.Mul64(economics.LastPrice, blocks)
	if baseHi != 0 {
		return 0, ErrOverflow
	}
	minimumHi, minimumLo := bits.Mul64(economics.LastPrice, economics.MinimumValidityBlocks)
	if minimumHi != 0 {
		return 0, ErrOverflow
	}
	threshold, carry := bits.Add64(minimumLo, 1, 0)
	if carry != 0 {
		return 0, ErrOverflow
	}
	if baseLo >= threshold {
		return baseLo, nil
	}
	return threshold, nil
}

// totalBatchAmount is InitialBalancePerChunk * 2^depth.
func totalBatchAmount(perChunk uint64, depth uint8) (*big.Int, error) {
	hi, lo := bits.Mul64(perChunk, uint64(1)<<depth)
	if hi != 0 {
		return nil, ErrOverflow
	}
	return new(big.Int).SetUint64(lo), nil
}

// nativeGasCost is ceil((ApproveGas+CreateGas)*GasPrice*(10000+margin)/10000).
// The caller's GasPrice is cloned before any arithmetic.
func nativeGasCost(gas GasEstimates, marginBPS uint32) (*big.Int, error) {
	price := new(big.Int).Set(gas.GasPrice)
	sum, carry := bits.Add64(gas.ApproveGas, gas.CreateGas, 0)
	if carry != 0 {
		return nil, ErrOverflow
	}
	result := new(big.Int).SetUint64(sum)
	result.Mul(result, price)
	result.Mul(result, new(big.Int).SetUint64(uint64(10000)+uint64(marginBPS)))
	result.Add(result, new(big.Int).SetUint64(9999))
	result.Quo(result, new(big.Int).SetUint64(10000))
	return result, nil
}

// ceilDiv is integer ceiling division for positive values.
func ceilDiv(numerator, denominator uint64) uint64 {
	result := numerator / denominator
	if numerator%denominator != 0 {
		result++
	}
	return result
}

// mulChecked multiplies two uint64s, reporting overflow.
func mulChecked(a, b uint64) (uint64, error) {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return 0, ErrOverflow
	}
	return lo, nil
}
