package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// Storage-operation errors are fixed and data-free. Unknown registries, foreign
// batches, non-members and missing optional dependencies deliberately collapse
// onto the same classes so a caller cannot enumerate registry or batch ids.
var (
	ErrStorageNotConfigured     = errors.New("controlplane: storage operations are not configured")
	ErrStorageNotFound          = errors.New("controlplane: storage resource not found")
	ErrStorageForbidden         = errors.New("controlplane: storage operation is not permitted")
	ErrStorageInvalid           = errors.New("controlplane: invalid storage request")
	ErrStorageUnavailable       = errors.New("controlplane: storage chain state is unavailable")
	ErrStorageBatchExpired      = errors.New("controlplane: postage batch is expired")
	ErrStorageQuoteStale        = errors.New("controlplane: storage quote is stale")
	ErrStorageConflict          = errors.New("controlplane: storage operation conflicts with existing state")
	ErrStorageInsufficientFunds = errors.New("controlplane: funding address does not cover the quoted amount")
)

const (
	defaultStampExpiringThreshold = 7 * 24 * time.Hour
	maxTopUpDays                  = 3650
)

// Stamp is the immutable public inventory row from the frozen v1 contract.
type Stamp struct {
	BatchID           string    `json:"batchId"`
	Label             string    `json:"label"`
	Management        bool      `json:"management"`
	Depth             uint8     `json:"depth"`
	BucketDepth       uint8     `json:"bucketDepth"`
	UtilizationBPS    uint32    `json:"utilizationBps"`
	CapacityBytes     int64     `json:"capacityBytes"`
	RemainingBalance  string    `json:"remainingBalance"`
	LastPrice         string    `json:"lastPrice"`
	EstimatedExpiryAt time.Time `json:"estimatedExpiryAt"`
	ExpiresInSeconds  int64     `json:"expiresInSeconds"`
	Status            string    `json:"status"`
}

// StampList is the immutable public stamp inventory response.
type StampList struct {
	RegistryID int64   `json:"registryId"`
	Stamps     []Stamp `json:"stamps"`
}

// TopUpQuote is the immutable public top-up quote from the frozen v1 contract.
type TopUpQuote struct {
	BatchID         string    `json:"batchId"`
	Days            int       `json:"days"`
	TopUpAmount     string    `json:"topUpAmount"`
	NativeGasCost   string    `json:"nativeGasCost"`
	LastPrice       string    `json:"lastPrice"`
	ValidForSeconds int64     `json:"validForSeconds"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

// Operation is the immutable public operation projection. Raw transactions,
// receipt bytes, nonces and internal failure details never cross this boundary.
type Operation struct {
	ID              int64     `json:"id"`
	RegistryID      int64     `json:"registryId"`
	Kind            string    `json:"kind"`
	State           string    `json:"state"`
	TransactionHash *string   `json:"transactionHash,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

// Repository is the immutable public repository projection.
type Repository struct {
	Name       string     `json:"name"`
	Mode       string     `json:"mode"`
	BatchID    *string    `json:"batchId"`
	TagCount   int64      `json:"tagCount"`
	LastPushAt *time.Time `json:"lastPushAt"`
	CreatedAt  time.Time  `json:"createdAt"`
}

// TopUpPricing is the priced top-up before any chain write. AmountPerChunk is
// the PostageStamp topUp argument (price per block * blocks); TotalBZZ is the
// approval amount actually transferred for the batch's 2^depth slots.
type TopUpPricing struct {
	AmountPerChunk *big.Int
	TotalBZZ       *big.Int
	NativeGasCost  *big.Int
	LastPrice      *big.Int
	ApproveGas     uint64
	TopUpGas       uint64
	GasFeeCap      *big.Int
	GasTipCap      *big.Int
	ValidUntil     time.Time
}

// TopUpQuoteSource prices and gas-estimates a top-up. ChainQuoteSource is the
// production implementation; tests supply deterministic fakes.
type TopUpQuoteSource interface {
	QuoteTopUp(ctx context.Context, owner common.Address, batchID [32]byte, depth uint8, days uint32) (TopUpPricing, error)
}

func (s *Service) storageNow() time.Time {
	if s != nil && s.StorageNow != nil {
		return s.StorageNow().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) repoClaimLease() time.Duration {
	if s != nil && s.repoNameClaimLease > 0 {
		return s.repoNameClaimLease
	}
	return DefaultRepoNameClaimLease
}

func (s *Service) repoClaimRenewInterval() time.Duration {
	if s != nil && s.repoNameClaimRenewInterval > 0 {
		return s.repoNameClaimRenewInterval
	}
	return s.repoClaimLease() / 3
}

func (s *Service) maintainRepoNameClaim(ctx context.Context, claim RepoNameClaim) (context.Context, func() error) {
	claimCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(s.repoClaimRenewInterval())
		defer ticker.Stop()
		for {
			select {
			case <-claimCtx.Done():
				done <- nil
				return
			case <-ticker.C:
				if err := s.Store.RenewRepoNameClaim(claimCtx, claim, s.storageNow(), s.repoClaimLease()); err != nil {
					cancel()
					done <- err
					return
				}
				if s.StorageAfterRepoClaimRenew != nil {
					s.StorageAfterRepoClaimRenew()
				}
			}
		}
	}()
	return claimCtx, func() error {
		cancel()
		return <-done
	}
}

func (s *Service) stampExpiringThreshold() time.Duration {
	if s != nil && s.StampExpiringThreshold > 0 {
		return s.StampExpiringThreshold
	}
	return defaultStampExpiringThreshold
}

// storageMembership resolves the action's registry and membership without
// leaking whether a registry or a membership is absent.
func (s *Service) storageMembership(ctx context.Context, userID, registryID int64) (Registry, Membership, error) {
	if s == nil || isNilDependency(s.Store) || registryID <= 0 || userID <= 0 {
		return Registry{}, Membership{}, ErrStorageNotFound
	}
	membership, err := s.Store.FindMembership(ctx, registryID, userID)
	if err != nil {
		return Registry{}, Membership{}, ErrStorageNotFound
	}
	reg, err := s.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return Registry{}, Membership{}, ErrStorageNotFound
	}
	return reg, membership, nil
}

func (s *Service) storageMember(ctx context.Context, userID, registryID int64) (Registry, error) {
	reg, _, err := s.storageMembership(ctx, userID, registryID)
	return reg, err
}

func stampCapacityBytes(depth uint8) int64 {
	if depth < 1 || depth > 51 {
		return 0
	}
	return int64(1) << (depth + 11)
}

func stampLabel(reg Registry, batch [32]byte) string {
	id := hex.EncodeToString(batch[:])
	if id == strings.ToLower(reg.DefaultStampBatchID) {
		return "management"
	}
	if len(id) >= 12 {
		return "stamp-" + id[:12]
	}
	return "stamp"
}

// ListStamps combines the durable batch inventory, the chain's normalised
// balance, the stamper's reservation usage and a block-time expiry estimate.
// The returned DTOs are fresh values: no persistence or chain record escapes.
func (s *Service) ListStamps(ctx context.Context, userID, registryID int64) (StampList, error) {
	reg, err := s.storageMember(ctx, userID, registryID)
	if err != nil {
		return StampList{}, err
	}
	if isNilDependency(s.Store) || isNilDependency(s.Postage) || s.Stamps == nil {
		return StampList{}, ErrStorageNotConfigured
	}
	if s.BlockTime <= 0 {
		return StampList{}, ErrStorageNotConfigured
	}
	batches, err := s.Store.ListRegistryStampBatches(ctx, registryID)
	if err != nil {
		return StampList{}, ErrStorageUnavailable
	}
	economics, err := s.Postage.Economics(ctx)
	if err != nil || economics.LastPrice == 0 {
		return StampList{}, ErrStorageUnavailable
	}
	price := new(big.Int).SetUint64(economics.LastPrice)
	owner := common.HexToAddress(reg.FeedOwnerAddress)
	if !common.IsHexAddress(reg.FeedOwnerAddress) {
		return StampList{}, ErrStorageUnavailable
	}
	now := s.storageNow()
	threshold := s.stampExpiringThreshold()
	out := StampList{RegistryID: registryID, Stamps: make([]Stamp, 0, len(batches))}
	for _, batch := range batches {
		state, err := s.Postage.Batch(ctx, batch.ID)
		if err != nil || state.Owner != owner {
			return StampList{}, ErrStorageUnavailable
		}
		remaining, err := stamper.RemainingBalance(state.NormalisedBalance, price, economics.BlockNumber, blockNumberUint64(state.LastUpdatedBlockNumber))
		if err != nil {
			return StampList{}, ErrStorageUnavailable
		}
		usage, err := s.Stamps.Usage(ctx, batch.ID)
		if err != nil {
			return StampList{}, ErrStorageUnavailable
		}
		seconds := remainingSeconds(remaining, price, s.BlockTime)
		status := "active"
		switch {
		case seconds <= 0:
			status = "expired"
		case seconds <= int64(threshold/time.Second):
			status = "expiring"
		}
		bps := uint32(0)
		if !math.IsNaN(usage.Utilization) && !math.IsInf(usage.Utilization, 0) && usage.Utilization > 0 {
			scaled := math.Floor(usage.Utilization * 10000)
			if scaled > 10000 {
				scaled = 10000
			}
			bps = uint32(scaled)
		}
		out.Stamps = append(out.Stamps, Stamp{
			BatchID:           hex.EncodeToString(batch.ID[:]),
			Label:             stampLabel(reg, batch.ID),
			Management:        hex.EncodeToString(batch.ID[:]) == strings.ToLower(reg.DefaultStampBatchID),
			Depth:             batch.Depth,
			BucketDepth:       batch.BucketDepth,
			UtilizationBPS:    bps,
			CapacityBytes:     stampCapacityBytes(batch.Depth),
			RemainingBalance:  remaining.String(),
			LastPrice:         price.String(),
			EstimatedExpiryAt: now.Add(time.Duration(seconds) * time.Second),
			ExpiresInSeconds:  seconds,
			Status:            status,
		})
	}
	return out, nil
}

func blockNumberUint64(v *big.Int) uint64 {
	if v == nil || v.Sign() < 0 || !v.IsUint64() {
		return math.MaxUint64
	}
	return v.Uint64()
}

func remainingSeconds(remaining, price *big.Int, blockTime time.Duration) int64 {
	if remaining == nil || price == nil || price.Sign() <= 0 || blockTime <= 0 || remaining.Sign() <= 0 {
		return 0
	}
	nanos := new(big.Int).Mul(remaining, big.NewInt(int64(blockTime)))
	nanos.Quo(nanos, price)
	seconds := new(big.Int).Quo(nanos, big.NewInt(int64(time.Second)))
	if !seconds.IsInt64() {
		return math.MaxInt64
	}
	return seconds.Int64()
}

// ChainQuoteSource also prices top-ups; shares the configured chain client,
// contract addresses, block time, quote TTL and gas margin with registry quotes.
func (s *ChainQuoteSource) QuoteTopUp(ctx context.Context, owner common.Address, _ [32]byte, depth uint8, days uint32) (TopUpPricing, error) {
	if s == nil || s.Client == nil || s.QuoteTTL <= 0 || s.BlockTime <= 0 || s.GasMarginBPS < 1 {
		return TopUpPricing{}, ErrStorageNotConfigured
	}
	if owner == (common.Address{}) || depth < 17 || depth > 40 || days == 0 {
		return TopUpPricing{}, ErrStorageInvalid
	}
	now := time.Now().UTC()
	economics, err := s.Client.Economics(ctx)
	if err != nil {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	if economics.LastPrice == 0 || economics.Paused {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	gasPrice, err := s.Client.GasPrice(ctx)
	if err != nil || gasPrice == nil || gasPrice.Sign() <= 0 {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	approveData, err := chainpkg.EncodeApprove(s.PostageContract, big.NewInt(1))
	if err != nil {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	approveEstimate, err := s.Client.EstimateGas(ctx, owner, s.BZZToken, approveData)
	if err != nil || approveEstimate == 0 {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	approveGas, fits := gasLimitWithMargin(approveEstimate, s.GasMarginBPS)
	if !fits {
		return TopUpPricing{}, ErrStorageInvalid
	}
	// topUp cannot be estimated before approval; this quote-time budget funds
	// the later estimated gas limit.
	topUpGas := topUpGasLimit
	blocks := int64(days) * 24 * int64(time.Hour)
	blockCount := blocks / int64(s.BlockTime)
	if blocks%int64(s.BlockTime) != 0 {
		blockCount++
	}
	if blockCount <= 0 {
		return TopUpPricing{}, ErrStorageInvalid
	}
	amount := new(big.Int).SetUint64(economics.LastPrice)
	amount.Mul(amount, big.NewInt(blockCount))
	if amount.BitLen() > 256 {
		return TopUpPricing{}, ErrStorageInvalid
	}
	total := new(big.Int).Lsh(new(big.Int).Set(amount), uint(depth))
	if total.BitLen() > 256 {
		return TopUpPricing{}, ErrStorageInvalid
	}
	if approveGas > math.MaxUint64-topUpGas {
		return TopUpPricing{}, ErrStorageInvalid
	}
	// Native gas is budgeted at the submitted fee cap: a node only accepts a
	// transaction when the sender holds gasLimit * maxFeePerGas.
	feeCap := new(big.Int).Mul(new(big.Int).Set(gasPrice), big.NewInt(2))
	gas := new(big.Int).SetUint64(approveGas + topUpGas)
	gas.Mul(gas, feeCap)
	gas.Mul(gas, big.NewInt(int64(10000+s.GasMarginBPS)))
	gas.Add(gas, big.NewInt(9999))
	gas.Quo(gas, big.NewInt(10000))
	validUntil := now.Add(s.QuoteTTL)
	return TopUpPricing{
		AmountPerChunk: amount,
		TotalBZZ:       total,
		NativeGasCost:  gas,
		LastPrice:      new(big.Int).SetUint64(economics.LastPrice),
		ApproveGas:     approveGas,
		TopUpGas:       topUpGas,
		GasFeeCap:      feeCap,
		GasTipCap:      new(big.Int).Set(gasPrice),
		ValidUntil:     validUntil,
	}, nil
}

// TopUpStartRequest is the frozen start request: a positive duration only. The
// caller never supplies an amount or gas price; those are re-derived from the
// current chain head so a quote can never be replayed stale.
type TopUpStartRequest struct {
	Days int `json:"days"`
}

func validTopUpDays(days int) bool {
	return days >= 1 && days <= maxTopUpDays
}

func parseStampBatchID(raw string) ([32]byte, error) {
	var id [32]byte
	if len(raw) != 64 {
		return id, ErrStorageNotFound
	}
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != 32 {
		return id, ErrStorageNotFound
	}
	copy(id[:], decoded)
	return id, nil
}

func (s *Service) ownedStampBatch(ctx context.Context, registryID int64, batchID [32]byte) (RegistryStampBatch, error) {
	if isNilDependency(s.Store) {
		return RegistryStampBatch{}, ErrStorageNotConfigured
	}
	batch, ok, err := s.Store.FindRegistryStampBatch(ctx, registryID, batchID)
	if err != nil {
		return RegistryStampBatch{}, ErrStorageUnavailable
	}
	if !ok {
		return RegistryStampBatch{}, ErrStorageNotFound
	}
	return batch, nil
}

// requireStorageManager authorizes an owner-funded chain write (top-up) through
// the capability primitive: only a membership whose role grants
// CapManageStorage (admin) may proceed. The role is the durable authority; no
// raw role string is compared here.
func (s *Service) requireStorageManager(ctx context.Context, userID, registryID int64) (Registry, error) {
	reg, member, err := s.storageMembership(ctx, userID, registryID)
	if err != nil {
		return Registry{}, err
	}
	capabilities, _ := CapabilitiesForRole(member.Role)
	if !capabilities.Has(CapManageStorage) {
		return Registry{}, ErrStorageForbidden
	}
	return reg, nil
}

func (s *Service) topUpPrice(ctx context.Context, reg Registry, batch RegistryStampBatch, days int) (TopUpPricing, error) {
	if isNilDependency(s.TopUpQuotes) {
		return TopUpPricing{}, ErrStorageNotConfigured
	}
	if !validTopUpDays(days) {
		return TopUpPricing{}, ErrStorageInvalid
	}
	if !common.IsHexAddress(reg.FeedOwnerAddress) {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	pricing, err := s.TopUpQuotes.QuoteTopUp(ctx, common.HexToAddress(reg.FeedOwnerAddress), batch.ID, batch.Depth, uint32(days))
	if err != nil {
		if errors.Is(err, ErrStorageInvalid) || errors.Is(err, ErrStorageNotConfigured) {
			return TopUpPricing{}, err
		}
		return TopUpPricing{}, ErrStorageUnavailable
	}
	if pricing.AmountPerChunk == nil || pricing.AmountPerChunk.Sign() <= 0 ||
		pricing.TotalBZZ == nil || pricing.TotalBZZ.Sign() <= 0 ||
		pricing.NativeGasCost == nil || pricing.NativeGasCost.Sign() < 0 ||
		pricing.LastPrice == nil || pricing.LastPrice.Sign() <= 0 ||
		pricing.ApproveGas == 0 || pricing.TopUpGas == 0 ||
		pricing.GasFeeCap == nil || pricing.GasFeeCap.Sign() <= 0 ||
		pricing.GasTipCap == nil || pricing.GasTipCap.Sign() <= 0 ||
		pricing.ApproveGas > math.MaxUint64-pricing.TopUpGas {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	if pricing.ValidUntil.IsZero() || !pricing.ValidUntil.After(s.storageNow()) {
		return TopUpPricing{}, ErrStorageQuoteStale
	}
	return pricing, nil
}

func topUpQuoteDTO(batchID [32]byte, days int, pricing TopUpPricing, now time.Time) TopUpQuote {
	valid := int64(pricing.ValidUntil.Sub(now) / time.Second)
	if valid < 1 {
		valid = 1
	}
	return TopUpQuote{
		BatchID:         hex.EncodeToString(batchID[:]),
		Days:            days,
		TopUpAmount:     pricing.AmountPerChunk.String(),
		NativeGasCost:   pricing.NativeGasCost.String(),
		LastPrice:       pricing.LastPrice.String(),
		ValidForSeconds: valid,
		ExpiresAt:       pricing.ValidUntil.UTC(),
	}
}

// GetTopUpQuote re-prices at the current head. Admin membership is required
// because the quote exists solely to authorize an owner-funded chain write.
func (s *Service) GetTopUpQuote(ctx context.Context, userID, registryID int64, batchID string, days int) (TopUpQuote, error) {
	reg, err := s.requireStorageManager(ctx, userID, registryID)
	if err != nil {
		return TopUpQuote{}, err
	}
	if !validTopUpDays(days) {
		return TopUpQuote{}, ErrStorageInvalid
	}
	id, err := parseStampBatchID(batchID)
	if err != nil {
		return TopUpQuote{}, err
	}
	batch, err := s.ownedStampBatch(ctx, registryID, id)
	if err != nil {
		return TopUpQuote{}, err
	}
	if batch.ExpiresAt != nil && !batch.ExpiresAt.After(s.storageNow()) {
		return TopUpQuote{}, ErrStorageBatchExpired
	}
	pricing, err := s.topUpPrice(ctx, reg, batch, days)
	if err != nil {
		return TopUpQuote{}, err
	}
	return topUpQuoteDTO(batch.ID, days, pricing, s.storageNow()), nil
}

func (s *Service) stampBatchFence(registryID int64, batchID [32]byte) ChainFence {
	return func(ctx context.Context) error {
		batch, err := s.ownedStampBatch(ctx, registryID, batchID)
		if err != nil {
			return err
		}
		if batch.ExpiresAt != nil && !batch.ExpiresAt.After(s.storageNow()) {
			return ErrStorageBatchExpired
		}
		return nil
	}
}

func operationState(status string) string {
	switch status {
	case ChainOperationStatusReserved:
		return "pending"
	case ChainOperationStatusSigned, ChainOperationStatusBroadcast:
		return "running"
	case ChainOperationStatusConfirmed:
		return "succeeded"
	default:
		return "failed"
	}
}

func operationDTO(op ChainOperation) Operation {
	var hash *string
	if op.TransactionHash != nil {
		copied := *op.TransactionHash
		hash = &copied
	}
	return Operation{
		ID:              op.ID,
		RegistryID:      op.RegistryID,
		Kind:            op.Kind,
		State:           operationState(op.Status),
		TransactionHash: hash,
		CreatedAt:       op.CreatedAt.UTC(),
		UpdatedAt:       op.UpdatedAt.UTC(),
	}
}

type storageTopUpCall struct {
	done chan struct{}
	op   Operation
	err  error
}

// topUpCall coalesces only concurrent in-flight starts. It never replays a
// completed top-up: the durable row is the authority, and once finish removes
// the call a later request becomes a new logical top-up.
func (s *Service) topUpCall(key string) (*storageTopUpCall, bool) {
	call := &storageTopUpCall{done: make(chan struct{})}
	actual, loaded := s.topUpCalls.LoadOrStore(key, call)
	if !loaded {
		return call, true
	}
	existing := actual.(*storageTopUpCall)
	<-existing.done
	return existing, false
}

func (s *Service) finishTopUpCall(key string, call *storageTopUpCall, op Operation, err error) {
	call.op, call.err = op, err
	s.topUpCalls.CompareAndDelete(key, call)
	close(call.done)
}

// StartTopUp resumes or creates ONE durable logical top-up. The quote accepted
// on the first call is persisted with the intent; a crash/retry reuses that
// exact request instead of re-pricing into different calldata. The duration is
// applied as max(existing expiry, now) + duration only after a confirmed topUp,
// and the resulting expiry is persisted before the intent is completed.
func (s *Service) StartTopUp(ctx context.Context, userID, registryID int64, batchID string, req TopUpStartRequest) (result Operation, err error) {
	reg, err := s.requireStorageManager(ctx, userID, registryID)
	if err != nil {
		return Operation{}, err
	}
	if !validTopUpDays(req.Days) {
		return Operation{}, ErrStorageInvalid
	}
	id, err := parseStampBatchID(batchID)
	if err != nil {
		return Operation{}, err
	}
	batch, err := s.ownedStampBatch(ctx, registryID, id)
	if err != nil {
		return Operation{}, err
	}
	if batch.ExpiresAt != nil && !batch.ExpiresAt.After(s.storageNow()) {
		return Operation{}, ErrStorageBatchExpired
	}
	if isNilDependency(s.ChainExecutor) || isNilDependency(s.TopUpQuotes) || isNilDependency(s.Funding) || isNilDependency(s.Store) {
		return Operation{}, ErrStorageNotConfigured
	}

	key := "topup\x00" + hex.EncodeToString(id[:]) + "\x00" + strconv.Itoa(req.Days)
	call, leader := s.topUpCall(key)
	if !leader {
		return call.op, call.err
	}
	defer func() { s.finishTopUpCall(key, call, result, err) }()

	// Serialise chain-writing storage operations in this process. The executor
	// coalesces at step granularity, so two different top-ups must never overlap
	// or the second could join the first's approve/topUp transaction.
	s.storageWriteMu.Lock()
	defer s.storageWriteMu.Unlock()

	now := s.storageNow()
	row, found, err := s.Store.FindActiveStorageTopUp(ctx, registryID, id, req.Days)
	if err != nil {
		return Operation{}, ErrStorageUnavailable
	}
	if !found {
		latest, ok, err := s.Store.FindLatestStorageTopUp(ctx, registryID, id, req.Days)
		if err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if ok && latest.Stage == storageTopUpStageCompleted && latest.QuoteExpiresAt.After(now) &&
			latest.TopUpOperationID != nil {
			op, err := s.Store.GetChainOperation(ctx, *latest.TopUpOperationID)
			if err != nil {
				return Operation{}, ErrStorageUnavailable
			}
			return operationDTO(op), nil
		}
		pricing, err := s.topUpPrice(ctx, reg, batch, req.Days)
		if err != nil {
			return Operation{}, err
		}
		balances, err := s.Funding.Balances(ctx, common.HexToAddress(reg.FeedOwnerAddress))
		if err != nil || balances.BZZ == nil || balances.Native == nil {
			return Operation{}, ErrStorageUnavailable
		}
		if balances.BZZ.Cmp(pricing.TotalBZZ) < 0 || balances.Native.Cmp(pricing.NativeGasCost) < 0 {
			return Operation{}, ErrStorageInsufficientFunds
		}
		intent := StorageTopUp{
			RegistryID: registryID,
			BatchID:    id,
			Days:       req.Days,
			Stage:      storageTopUpStageQuoted,
			Pricing:    pricing,
		}
		row, err = s.Store.CreateOrResumeStorageTopUp(ctx, intent, now)
		if err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpPersist != nil {
			if err := s.StorageAfterTopUpPersist(); err != nil {
				return Operation{}, err
			}
		}
	}

	if row.Stage == storageTopUpStageQuoted || row.Stage == storageTopUpStageApproveReserved {
		bound, approveOp, err := s.Store.ReserveStorageTopUpApproveOperation(ctx, row.ID)
		if err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if row.Stage == storageTopUpStageQuoted && s.StorageAfterTopUpApproveReserve != nil {
			if err := s.StorageAfterTopUpApproveReserve(); err != nil {
				return Operation{}, err
			}
		}
		row = bound
		approved, err := s.ChainExecutor.ExecuteApproveExact(ctx, approveOp.ID, registryID, ChainOperationKindTopUp, ApproveRequest{
			Spender:   s.ChainExecutor.postageContract,
			Amount:    new(big.Int).Set(row.Pricing.TotalBZZ),
			GasLimit:  row.Pricing.ApproveGas,
			GasFeeCap: new(big.Int).Set(row.Pricing.GasFeeCap),
			GasTipCap: new(big.Int).Set(row.Pricing.GasTipCap),
		}, s.stampBatchFence(registryID, id))
		if err != nil {
			if chainFailureTerminal(err) {
				_ = s.Store.FailStorageTopUp(ctx, row.ID, s.storageNow())
			}
			return Operation{}, err
		}
		if approved.Status != ChainOperationStatusConfirmed {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpApprove != nil {
			if err := s.StorageAfterTopUpApprove(); err != nil {
				return Operation{}, err
			}
		}
		if err := s.Store.MarkStorageTopUpApproved(ctx, row.ID, approved.ID, s.storageNow()); err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		row.Stage = storageTopUpStageApproved
	}

	if row.Stage == storageTopUpStageApproved || row.Stage == storageTopUpStageTopUpReserved {
		bound, topUpOp, err := s.Store.ReserveStorageTopUpTopUpOperation(ctx, row.ID)
		if err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if row.Stage == storageTopUpStageApproved && s.StorageAfterTopUpTopUpReserve != nil {
			if err := s.StorageAfterTopUpTopUpReserve(); err != nil {
				return Operation{}, err
			}
		}
		row = bound
		topUpReq := TopUpRequest{
			BatchID:        id,
			AmountPerChunk: new(big.Int).Set(row.Pricing.AmountPerChunk),
			GasLimit:       row.Pricing.TopUpGas,
			GasFeeCap:      new(big.Int).Set(row.Pricing.GasFeeCap),
			GasTipCap:      new(big.Int).Set(row.Pricing.GasTipCap),
		}
		if len(topUpOp.RawTransaction) == 0 {
			topUpReq.GasLimit, err = s.ChainExecutor.EstimateTopUpGas(ctx, common.HexToAddress(reg.FeedOwnerAddress), topUpReq, row.Pricing.TopUpGas)
			if err != nil {
				log.Printf("storage topUp: registry %d: %v", registryID, err)
				return Operation{}, errors.Join(ErrStorageUnavailable, err)
			}
		}
		op, err := s.ChainExecutor.ExecuteTopUpExact(ctx, topUpOp.ID, registryID, topUpReq)
		if err != nil {
			if chainFailureTerminal(err) {
				_ = s.Store.FailStorageTopUp(ctx, row.ID, s.storageNow())
			}
			return Operation{}, err
		}
		if op.Status != ChainOperationStatusConfirmed {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpConfirm != nil {
			if err := s.StorageAfterTopUpConfirm(); err != nil {
				return Operation{}, err
			}
		}
		target, err := s.Store.ConfirmStorageTopUp(ctx, row.ID, op.ID, row.Days, s.storageNow())
		if err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpExpiry != nil {
			if err := s.StorageAfterTopUpExpiry(); err != nil {
				return Operation{}, err
			}
		}
		if err := s.Store.ExtendStampBatchExpiry(ctx, registryID, id, target); err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpExpiryApplied != nil {
			if err := s.StorageAfterTopUpExpiryApplied(); err != nil {
				return Operation{}, err
			}
		}
		if err := s.Store.CompleteStorageTopUp(ctx, row.ID, s.storageNow()); err != nil {
			return Operation{}, ErrStorageUnavailable
		}
		if s.StorageAfterTopUpCompleted != nil {
			if err := s.StorageAfterTopUpCompleted(); err != nil {
				return Operation{}, err
			}
		}
		return operationDTO(op), nil
	}

	if row.Stage != storageTopUpStageConfirmed || row.ResultingExpiryAt == nil || row.TopUpOperationID == nil {
		return Operation{}, ErrStorageUnavailable
	}
	if err := s.Store.ExtendStampBatchExpiry(ctx, registryID, id, *row.ResultingExpiryAt); err != nil {
		return Operation{}, ErrStorageUnavailable
	}
	if s.StorageAfterTopUpExpiryApplied != nil {
		if err := s.StorageAfterTopUpExpiryApplied(); err != nil {
			return Operation{}, err
		}
	}
	if err := s.Store.CompleteStorageTopUp(ctx, row.ID, s.storageNow()); err != nil {
		return Operation{}, ErrStorageUnavailable
	}
	if s.StorageAfterTopUpCompleted != nil {
		if err := s.StorageAfterTopUpCompleted(); err != nil {
			return Operation{}, err
		}
	}
	op, err := s.Store.GetChainOperation(ctx, *row.TopUpOperationID)
	if err != nil {
		return Operation{}, ErrStorageUnavailable
	}
	return operationDTO(op), nil
}

// GetTopUpStatus reads one durable operation, scoped to its registry membership.
// A top-up id from another registry is indistinguishable from an unknown id.
func (s *Service) GetTopUpStatus(ctx context.Context, userID, registryID, operationID int64) (Operation, error) {
	if _, err := s.storageMember(ctx, userID, registryID); err != nil {
		return Operation{}, err
	}
	if isNilDependency(s.Store) || operationID <= 0 || registryID <= 0 {
		return Operation{}, ErrStorageNotFound
	}
	op, err := s.Store.GetChainOperation(ctx, operationID)
	if err != nil || op.RegistryID != registryID || op.Kind != ChainOperationKindTopUp {
		return Operation{}, ErrStorageNotFound
	}
	return operationDTO(op), nil
}

// RepositoryCreateRequest is the service-level union of the frozen
// RepositoryCreateManagement and RepositoryCreateDedicated request bodies.
type RepositoryCreateRequest struct {
	Name         string `json:"name"`
	Mode         string `json:"mode"`
	SizeBytes    int64  `json:"sizeBytes,omitempty"`
	DurationDays int    `json:"durationDays,omitempty"`
	Redundancy   string `json:"redundancy,omitempty"`
}

func validRepositoryMode(mode string) bool {
	return mode == "management" || mode == "dedicated"
}

var storageRepositoryNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)

func repositoryCreateMatchesRequest(row RepositoryCreate, req RepositoryCreateRequest) bool {
	if row.Mode != req.Mode {
		return false
	}
	if req.Mode == "management" {
		return true
	}
	return row.SizeBytes == req.SizeBytes && row.DurationDays == req.DurationDays && row.Redundancy == req.Redundancy
}

// CreateRepository explicitly creates a repository index entry. Both modes
// first claim a durable repository-name intent under the short index critical
// section. Dedicated purchases then quote, reserve exact chain identities, and
// execute outside the index lock; publication reacquires the lock and only
// accepts the batch bound to that same durable intent.
func (s *Service) CreateRepository(ctx context.Context, userID, registryID int64, req RepositoryCreateRequest) (repo Repository, err error) {
	reg, member, err := s.storageMembership(ctx, userID, registryID)
	if err != nil {
		return Repository{}, err
	}
	// Repository creation is authorized through the capability primitive:
	// admin and maintainer grant CapManageRepositories; writer/reader do not.
	capabilities, _ := CapabilitiesForRole(member.Role)
	if !capabilities.Has(CapManageRepositories) {
		return Repository{}, ErrStorageForbidden
	}
	if !storageRepositoryNamePattern.MatchString(req.Name) || !validRepositoryMode(req.Mode) {
		return Repository{}, ErrStorageInvalid
	}
	if isNilDependency(s.RepoIndex) || isNilDependency(s.Store) {
		return Repository{}, ErrStorageNotConfigured
	}
	if req.Mode == "dedicated" {
		if isNilDependency(s.Quotes) || isNilDependency(s.Funding) || isNilDependency(s.ChainExecutor) {
			return Repository{}, ErrStorageNotConfigured
		}
		if _, _, err := normalizeQuoteInputs(RegistryQuoteInputs{
			SizeBytes: uint64(req.SizeBytes), DurationDays: uint64(req.DurationDays), Redundancy: req.Redundancy,
		}); err != nil {
			return Repository{}, ErrStorageInvalid
		}
	}
	now := s.storageNow()

	managementBatch, err := parseStampBatchID(reg.DefaultStampBatchID)
	if err != nil {
		return Repository{}, ErrStorageNotFound
	}
	storedManagement, err := s.ownedStampBatch(ctx, registryID, managementBatch)
	if err != nil {
		return Repository{}, err
	}
	if storedManagement.ExpiresAt != nil && !storedManagement.ExpiresAt.After(now) {
		return Repository{}, ErrStorageBatchExpired
	}
	switch req.Mode {
	case "management":
		if req.SizeBytes != 0 || req.DurationDays != 0 || req.Redundancy != "" {
			return Repository{}, ErrStorageInvalid
		}
	case "dedicated":
		if req.SizeBytes <= 0 || req.DurationDays <= 0 || (req.Redundancy != "none" && req.Redundancy != "medium") {
			return Repository{}, ErrStorageInvalid
		}
	}

	var row RepositoryCreate
	var resolved Repository
	var resolvedOK bool
	var claim RepoNameClaim
	claimErr := s.RepoIndex.WithRepoWriteLock(ctx, reg, req.Name, func(entry spec.RepoIndexEntry, exists bool) error {
		active, found, ferr := s.Store.FindActiveRepositoryCreate(ctx, registryID, req.Name)
		if ferr != nil {
			return ErrStorageUnavailable
		}
		if found {
			if !repositoryCreateMatchesRequest(active, req) {
				return ErrStorageConflict
			}
			row = active
			if exists {
				stampMatches := row.Mode == "management" && entry.Stamp == spec.RepoIndexStampManagement
				if row.Mode == "dedicated" && row.BatchID != nil {
					stampMatches = entry.Stamp == hex.EncodeToString(row.BatchID[:])
				}
				if !stampMatches {
					if failErr := s.Store.FailRepositoryCreate(ctx, row.ID, true, s.storageNow()); failErr != nil {
						return ErrStorageUnavailable
					}
					return ErrStorageConflict
				}
			}
			owned, cerr := s.Store.AcquireRepoNameClaim(ctx, registryID, req.Name, RepoNameClaimKindCreate, row.ID, now, s.repoClaimLease())
			if cerr != nil {
				if errors.Is(cerr, ErrRepoNameClaimed) {
					if failErr := s.Store.FailRepositoryCreate(ctx, row.ID, true, s.storageNow()); failErr != nil {
						return ErrStorageUnavailable
					}
					return ErrStorageConflict
				}
				return ErrStorageUnavailable
			}
			claim = owned
			if s.StorageAfterRepoReserve != nil {
				if err := s.StorageAfterRepoReserve(); err != nil {
					return err
				}
			}
			return nil
		}
		if exists {
			latest, ok, lerr := s.Store.FindLatestRepositoryCreate(ctx, registryID, req.Name)
			if lerr != nil {
				return ErrStorageUnavailable
			}
			stampMatches := latest.BatchID != nil && entry.Stamp == hex.EncodeToString(latest.BatchID[:])
			if req.Mode == "management" {
				stampMatches = entry.Stamp == spec.RepoIndexStampManagement
			}
			if ok && latest.Stage == repositoryCreateStageCompleted && latest.BatchID != nil &&
				repositoryCreateMatchesRequest(latest, req) && stampMatches {
				if req.Mode == "management" || (latest.QuoteExpiresAt != nil && latest.QuoteExpiresAt.After(now)) {
					resolved = repositoryFromIntent(latest)
					resolvedOK = true
					return nil
				}
			}
			if req.Mode == "management" && entry.Stamp == spec.RepoIndexStampManagement {
				created := now
				if parsed, perr := time.Parse(time.RFC3339, entry.CreatedAt); perr == nil {
					created = parsed
				}
				batchHex := hex.EncodeToString(managementBatch[:])
				resolved = Repository{Name: req.Name, Mode: req.Mode, BatchID: &batchHex, TagCount: 0, CreatedAt: created.UTC()}
				resolvedOK = true
				return nil
			}
			return ErrStorageConflict
		}
		intent := RepositoryCreate{
			RegistryID: registryID, Name: req.Name, Mode: req.Mode, Stage: repositoryCreateStageReserved,
			SizeBytes: req.SizeBytes, DurationDays: req.DurationDays, Redundancy: req.Redundancy,
		}
		if req.Mode == "management" {
			intent.BatchID = &managementBatch
		}
		claimed, cerr := s.Store.CreateOrResumeRepositoryCreate(ctx, intent, now)
		if cerr != nil {
			if errors.Is(cerr, ErrStorageConflict) {
				return ErrStorageConflict
			}
			return ErrStorageUnavailable
		}
		if !repositoryCreateMatchesRequest(claimed, req) {
			return ErrStorageConflict
		}
		row = claimed
		dur := s.repoClaimLease()
		owned, cerr := s.Store.AcquireRepoNameClaim(ctx, registryID, req.Name, RepoNameClaimKindCreate, row.ID, now, dur)
		if cerr != nil {
			if errors.Is(cerr, ErrRepoNameClaimed) {
				if failErr := s.Store.FailRepositoryCreate(ctx, row.ID, true, s.storageNow()); failErr != nil {
					return ErrStorageUnavailable
				}
				return ErrStorageConflict
			}
			return ErrStorageUnavailable
		}
		claim = owned
		if s.StorageAfterRepoReserve != nil {
			if err := s.StorageAfterRepoReserve(); err != nil {
				return err
			}
		}
		return nil
	})
	if claimErr != nil {
		if errors.Is(claimErr, ErrStorageConflict) || errors.Is(claimErr, ErrStorageInvalid) ||
			errors.Is(claimErr, ErrStorageNotFound) || errors.Is(claimErr, ErrStorageForbidden) ||
			errors.Is(claimErr, ErrStorageBatchExpired) {
			return Repository{}, claimErr
		}
		return Repository{}, ErrStorageUnavailable
	}
	if resolvedOK {
		return resolved, nil
	}
	workCtx, stopRenewal := s.maintainRepoNameClaim(ctx, claim)
	var result Repository
	if req.Mode == "management" {
		result, err = s.publishManagementRepository(workCtx, reg, req, row, claim)
	} else {
		result, err = s.resumeDedicatedRepositoryCreate(workCtx, reg, req, row, now, claim)
	}
	renewErr := stopRenewal()
	if renewErr != nil {
		return Repository{}, ErrStorageUnavailable
	}
	if err != nil {
		return Repository{}, err
	}
	if err := s.Store.CompleteRepoNameClaim(ctx, claim, s.storageNow()); err != nil {
		return Repository{}, ErrStorageUnavailable
	}
	return result, nil
}

func repositoryFromIntent(row RepositoryCreate) Repository {
	var batchHex *string
	if row.BatchID != nil {
		v := hex.EncodeToString(row.BatchID[:])
		batchHex = &v
	}
	return Repository{Name: row.Name, Mode: row.Mode, BatchID: batchHex, TagCount: 0, CreatedAt: row.CreatedAt.UTC()}
}

func (s *Service) publishManagementRepository(ctx context.Context, reg Registry, req RepositoryCreateRequest, row RepositoryCreate, claim RepoNameClaim) (Repository, error) {
	if row.Mode != "management" || row.BatchID == nil {
		return Repository{}, ErrStorageConflict
	}
	batchHex := hex.EncodeToString(row.BatchID[:])
	stamp := spec.RepoIndexStampManagement
	if row.Stage == repositoryCreateStageReserved {
		if err := s.Store.MarkRepositoryPendingIndex(ctx, row.ID, s.storageNow()); err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		row.Stage = repositoryCreateStagePending
	}
	if row.Stage != repositoryCreateStagePending {
		return Repository{}, ErrStorageConflict
	}
	err := s.RepoIndex.WithRepoWriteLock(ctx, reg, req.Name, func(entry spec.RepoIndexEntry, exists bool) error {
		if exists && entry.Stamp != stamp {
			return ErrStorageConflict
		}
		return s.RepoIndex.EnsureRepoForClaimLocked(ctx, reg, req.Name, stamp, row.ID, claim)
	})
	if err != nil {
		if errors.Is(err, ErrStorageConflict) {
			return Repository{}, ErrStorageConflict
		}
		return Repository{}, ErrStorageUnavailable
	}
	if s.StorageAfterRepoIndex != nil {
		if err := s.StorageAfterRepoIndex(); err != nil {
			return Repository{}, err
		}
	}
	if err := s.Store.CompleteRepositoryCreate(ctx, row.ID, s.storageNow()); err != nil {
		return Repository{}, ErrStorageUnavailable
	}
	if s.StorageAfterRepoCompleted != nil {
		if err := s.StorageAfterRepoCompleted(); err != nil {
			return Repository{}, err
		}
	}
	return Repository{Name: req.Name, Mode: req.Mode, BatchID: &batchHex, TagCount: 0, CreatedAt: row.CreatedAt.UTC()}, nil
}

func (s *Service) newDedicatedRepositoryCreate(ctx context.Context, reg Registry, req RepositoryCreateRequest, now time.Time) (RepositoryCreate, error) {
	if isNilDependency(s.Quotes) || isNilDependency(s.ChainExecutor) || isNilDependency(s.Funding) || !common.IsHexAddress(reg.FeedOwnerAddress) {
		return RepositoryCreate{}, ErrStorageNotConfigured
	}
	owner := common.HexToAddress(reg.FeedOwnerAddress)
	priced, err := s.Quotes.Quote(ctx, owner, RegistryQuoteInputs{
		SizeBytes: uint64(req.SizeBytes), DurationDays: uint64(req.DurationDays), Redundancy: req.Redundancy,
	})
	if err != nil {
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	q := priced.Quote
	if q.Depth < 17 || q.Depth > 40 || q.InitialBalancePerChunk == nil || q.InitialBalancePerChunk.Sign() <= 0 ||
		q.TotalBZZ == nil || q.TotalBZZ.Sign() <= 0 || q.NativeGasCost == nil || q.NativeGasCost.Sign() < 0 ||
		q.ApproveGas == 0 || q.CreateGas == 0 || priced.GasFeeCap == nil || priced.GasFeeCap.Sign() <= 0 ||
		priced.GasTipCap == nil || priced.GasTipCap.Sign() <= 0 || q.ValidUntil.IsZero() || !q.ValidUntil.After(now) {
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	if q.ApproveGas > math.MaxUint64-q.CreateGas {
		return RepositoryCreate{}, ErrStorageInvalid
	}
	balances, err := s.Funding.Balances(ctx, owner)
	if err != nil || balances.BZZ == nil || balances.Native == nil {
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	if balances.BZZ.Cmp(q.TotalBZZ) < 0 || balances.Native.Cmp(q.NativeGasCost) < 0 {
		return RepositoryCreate{}, ErrStorageInsufficientFunds
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return RepositoryCreate{}, ErrStorageUnavailable
	}
	validUntil := q.ValidUntil.UTC()
	return RepositoryCreate{
		RegistryID: reg.ID, Name: req.Name, Mode: "dedicated", SizeBytes: req.SizeBytes,
		DurationDays: req.DurationDays, Redundancy: req.Redundancy,
		Stage: repositoryCreateStageReserved, BatchNonce: &nonce,
		Depth: q.Depth, InitialBalancePerChunk: new(big.Int).Set(q.InitialBalancePerChunk),
		TotalBZZ: new(big.Int).Set(q.TotalBZZ), NativeGasCost: new(big.Int).Set(q.NativeGasCost),
		ApproveGas: q.ApproveGas, CreateGas: q.CreateGas,
		GasFeeCap: new(big.Int).Set(priced.GasFeeCap), GasTipCap: new(big.Int).Set(priced.GasTipCap),
		QuoteExpiresAt: &validUntil,
	}, nil
}

func (s *Service) resumeDedicatedRepositoryCreate(ctx context.Context, reg Registry, req RepositoryCreateRequest, row RepositoryCreate, now time.Time, claim RepoNameClaim) (Repository, error) {
	if row.Mode != "dedicated" {
		return Repository{}, ErrStorageConflict
	}
	if row.QuoteExpiresAt == nil || row.BatchNonce == nil {
		if row.Stage != repositoryCreateStageReserved {
			return Repository{}, ErrStorageUnavailable
		}
		intent, err := s.newDedicatedRepositoryCreate(ctx, reg, req, now)
		if err != nil {
			return Repository{}, err
		}
		bound, err := s.Store.BindRepositoryQuote(ctx, row.ID, intent, s.storageNow())
		if err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		if bound.QuoteExpiresAt == nil || bound.BatchNonce == nil {
			return Repository{}, ErrStorageUnavailable
		}
		row = bound
		if s.StorageAfterRepoQuote != nil {
			if err := s.StorageAfterRepoQuote(); err != nil {
				return Repository{}, err
			}
		}
	}
	if row.BatchNonce == nil || row.TotalBZZ == nil || row.InitialBalancePerChunk == nil ||
		row.NativeGasCost == nil || row.GasFeeCap == nil || row.GasTipCap == nil {
		return Repository{}, ErrStorageUnavailable
	}
	owner := common.HexToAddress(reg.FeedOwnerAddress)

	if row.Stage == repositoryCreateStageReserved || row.Stage == repositoryCreateStageApproveReserved {
		bound, approveOp, err := s.Store.ReserveRepositoryApproveOperation(ctx, row.ID)
		if err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		if row.Stage == repositoryCreateStageReserved && s.StorageAfterRepoApproveReserve != nil {
			if err := s.StorageAfterRepoApproveReserve(); err != nil {
				return Repository{}, err
			}
		}
		row = bound
		approved, err := s.ChainExecutor.ExecuteApproveExact(ctx, approveOp.ID, reg.ID, ChainOperationKindBuy, ApproveRequest{
			Spender: s.ChainExecutor.postageContract, Amount: new(big.Int).Set(row.TotalBZZ),
			GasLimit: row.ApproveGas, GasFeeCap: new(big.Int).Set(row.GasFeeCap), GasTipCap: new(big.Int).Set(row.GasTipCap),
		}, nil)
		if err != nil {
			if chainFailureTerminal(err) {
				if failErr := s.Store.FailRepositoryCreate(ctx, row.ID, false, s.storageNow()); failErr != nil {
					return Repository{}, ErrStorageUnavailable
				}
				_ = s.Store.ReleaseRepoNameClaim(ctx, claim, s.storageNow())
			}
			return Repository{}, err
		}
		if approved.Status != ChainOperationStatusConfirmed {
			return Repository{}, ErrStorageUnavailable
		}
		if s.StorageAfterRepoApprove != nil {
			if err := s.StorageAfterRepoApprove(); err != nil {
				return Repository{}, err
			}
		}
		if err := s.Store.MarkRepositoryApproved(ctx, row.ID, approved.ID, s.storageNow()); err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		row.Stage = repositoryCreateStageApproved
	}

	if row.Stage == repositoryCreateStageApproved || row.Stage == repositoryCreateStageCreateReserved {
		bound, createOp, err := s.Store.ReserveRepositoryCreateOperation(ctx, row.ID)
		if err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		if row.Stage == repositoryCreateStageApproved && s.StorageAfterRepoCreateReserve != nil {
			if err := s.StorageAfterRepoCreateReserve(); err != nil {
				return Repository{}, err
			}
		}
		row = bound
		createReq := CreateBatchRequest{
			Owner: owner, InitialBalance: new(big.Int).Set(row.InitialBalancePerChunk),
			Depth: row.Depth, BucketDepth: chainpkg.BucketDepth, BatchNonce: *row.BatchNonce, Immutable: true,
			GasLimit: row.CreateGas, GasFeeCap: new(big.Int).Set(row.GasFeeCap), GasTipCap: new(big.Int).Set(row.GasTipCap),
		}
		if len(createOp.RawTransaction) == 0 {
			createReq.GasLimit, err = s.ChainExecutor.EstimateCreateBatchGas(ctx, createReq, row.CreateGas)
			if err != nil {
				log.Printf("repository createBatch: registry %d: %v", reg.ID, err)
				return Repository{}, errors.Join(ErrStorageUnavailable, err)
			}
		}
		op, created, err := s.ChainExecutor.ExecuteCreateBatchExact(ctx, createOp.ID, reg.ID, createReq)
		if err != nil {
			if chainFailureTerminal(err) {
				if failErr := s.Store.FailRepositoryCreate(ctx, row.ID, false, s.storageNow()); failErr != nil {
					return Repository{}, ErrStorageUnavailable
				}
				_ = s.Store.ReleaseRepoNameClaim(ctx, claim, s.storageNow())
			}
			return Repository{}, err
		}
		if created == nil || created.Owner != owner || created.Depth != row.Depth ||
			created.BucketDepth != chainpkg.BucketDepth || !created.Immutable || created.BatchID == ([32]byte{}) {
			return Repository{}, ErrStorageUnavailable
		}
		if s.StorageAfterRepoCreate != nil {
			if err := s.StorageAfterRepoCreate(); err != nil {
				return Repository{}, err
			}
		}
		if err := s.Store.CommitRepositoryCreateBatch(ctx, row.ID, op.ID, created, s.storageNow()); err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		batch := created.BatchID
		row.BatchID = &batch
		row.Stage = repositoryCreateStagePersisted
		if s.StorageAfterRepoBatch != nil {
			if err := s.StorageAfterRepoBatch(); err != nil {
				return Repository{}, err
			}
		}
	}

	if row.Stage == repositoryCreateStagePersisted {
		if err := s.Store.MarkRepositoryPendingIndex(ctx, row.ID, s.storageNow()); err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		row.Stage = repositoryCreateStagePending
	}
	if row.Stage != repositoryCreateStagePending || row.BatchID == nil {
		return Repository{}, ErrStorageConflict
	}
	batchHex := hex.EncodeToString(row.BatchID[:])
	err := s.RepoIndex.WithRepoWriteLock(ctx, reg, req.Name, func(entry spec.RepoIndexEntry, exists bool) error {
		if exists && entry.Stamp != batchHex {
			return ErrStorageConflict
		}
		return s.RepoIndex.EnsureRepoForClaimLocked(ctx, reg, req.Name, batchHex, row.ID, claim)
	})
	if err != nil {
		if errors.Is(err, ErrStorageConflict) {
			return Repository{}, ErrStorageConflict
		}
		return Repository{}, ErrStorageUnavailable
	}
	if s.StorageAfterRepoIndex != nil {
		if err := s.StorageAfterRepoIndex(); err != nil {
			return Repository{}, err
		}
	}
	if err := s.Store.CompleteRepositoryCreate(ctx, row.ID, s.storageNow()); err != nil {
		return Repository{}, ErrStorageUnavailable
	}
	if s.StorageAfterRepoCompleted != nil {
		if err := s.StorageAfterRepoCompleted(); err != nil {
			return Repository{}, err
		}
	}
	return Repository{Name: req.Name, Mode: "dedicated", BatchID: &batchHex, TagCount: 0, CreatedAt: row.CreatedAt.UTC()}, nil
}
