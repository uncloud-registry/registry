package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"math/big"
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
	ErrStorageNotConfigured = errors.New("controlplane: storage operations are not configured")
	ErrStorageNotFound      = errors.New("controlplane: storage resource not found")
	ErrStorageForbidden     = errors.New("controlplane: storage operation is not permitted")
	ErrStorageInvalid       = errors.New("controlplane: invalid storage request")
	ErrStorageUnavailable   = errors.New("controlplane: storage chain state is unavailable")
	ErrStorageBatchExpired  = errors.New("controlplane: postage batch is expired")
	ErrStorageQuoteStale    = errors.New("controlplane: storage quote is stale")
	ErrStorageConflict      = errors.New("controlplane: storage operation conflicts with existing state")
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
func (s *ChainQuoteSource) QuoteTopUp(ctx context.Context, owner common.Address, batchID [32]byte, depth uint8, days uint32) (TopUpPricing, error) {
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
	approveGas, err := s.Client.EstimateGas(ctx, owner, s.BZZToken, approveData)
	if err != nil || approveGas == 0 {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	topUpData, err := chainpkg.EncodeTopUp(batchID, big.NewInt(1))
	if err != nil {
		return TopUpPricing{}, ErrStorageUnavailable
	}
	topUpGas, err := s.Client.EstimateGas(ctx, owner, s.PostageContract, topUpData)
	if err != nil || topUpGas == 0 {
		return TopUpPricing{}, ErrStorageUnavailable
	}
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
	gas := new(big.Int).SetUint64(approveGas + topUpGas)
	gas.Mul(gas, new(big.Int).Set(gasPrice))
	gas.Mul(gas, big.NewInt(int64(10000+s.GasMarginBPS)))
	gas.Add(gas, big.NewInt(9999))
	gas.Quo(gas, big.NewInt(10000))
	feeCap := new(big.Int).Mul(new(big.Int).Set(gasPrice), big.NewInt(2))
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

func (s *Service) requireAdmin(ctx context.Context, userID, registryID int64) (Registry, error) {
	reg, member, err := s.storageMembership(ctx, userID, registryID)
	if err != nil {
		return Registry{}, err
	}
	if member.Role != RoleAdmin {
		return Registry{}, ErrStorageForbidden
	}
	return reg, nil
}

func (s *Service) topUpPrice(ctx context.Context, reg Registry, batch RegistryStampBatch, days int) (TopUpPricing, error) {
	if s.TopUpQuotes == nil {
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
		pricing.GasTipCap == nil || pricing.GasTipCap.Sign() <= 0 {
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
	reg, err := s.requireAdmin(ctx, userID, registryID)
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
	done    chan struct{}
	op      Operation
	err     error
	expires time.Time
}

// topUpCall coalesces requests while one is in flight and replays a successful
// result until its quote window ends. There is no client idempotency key in the
// frozen start body, so the quote lifetime is the defensible duplicate window.
func (s *Service) topUpCall(key string) (*storageTopUpCall, bool) {
	for {
		call := &storageTopUpCall{done: make(chan struct{})}
		actual, loaded := s.topUpCalls.LoadOrStore(key, call)
		if !loaded {
			return call, true
		}
		existing := actual.(*storageTopUpCall)
		<-existing.done
		if existing.err == nil && s.storageNow().Before(existing.expires) {
			return existing, false
		}
		s.topUpCalls.CompareAndDelete(key, existing)
	}
}

func (s *Service) finishTopUpCall(key string, call *storageTopUpCall, op Operation, err error, expires time.Time) {
	call.op, call.err, call.expires = op, err, expires
	if err != nil {
		s.topUpCalls.CompareAndDelete(key, call)
	}
	close(call.done)
}

// StartTopUp re-quotes at the head, checks the owner's balances, then executes
// approve followed by topUp through the ONE durable executor. Concurrent
// identical starts coalesce onto the same call instead of reserving a second
// operation. The duration is extended forward-only only after a confirmed
// receipt.
func (s *Service) StartTopUp(ctx context.Context, userID, registryID int64, batchID string, req TopUpStartRequest) (Operation, error) {
	reg, err := s.requireAdmin(ctx, userID, registryID)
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
	if isNilDependency(s.ChainExecutor) {
		return Operation{}, ErrStorageNotConfigured
	}

	key := "topup\x00" + hex.EncodeToString(id[:]) + "\x00" + strconv.Itoa(req.Days)
	call, leader := s.topUpCall(key)
	if !leader {
		return call.op, call.err
	}
	// Serialise chain-writing storage operations in this process. The executor
	// coalesces at step granularity, so two different top-ups must never overlap
	// or the second could join the first's approve/topUp transaction.
	s.storageWriteMu.Lock()
	defer s.storageWriteMu.Unlock()

	var op ChainOperation
	var pricing TopUpPricing
	defer func() { s.finishTopUpCall(key, call, operationDTO(op), err, pricing.ValidUntil) }()

	pricing, err = s.topUpPrice(ctx, reg, batch, req.Days)
	if err != nil {
		return Operation{}, err
	}
	if s.Funding != nil {
		balances, err := s.Funding.Balances(ctx, common.HexToAddress(reg.FeedOwnerAddress))
		if err != nil || balances.BZZ == nil || balances.Native == nil ||
			balances.BZZ.Cmp(pricing.TotalBZZ) < 0 || balances.Native.Cmp(pricing.NativeGasCost) < 0 {
			return Operation{}, ErrStorageUnavailable
		}
	}

	fence := s.stampBatchFence(registryID, id)
	approved, err := s.ChainExecutor.ExecuteApproveFenced(ctx, registryID, ChainOperationKindTopUp, ApproveRequest{
		Spender:   s.ChainExecutor.postageContract,
		Amount:    new(big.Int).Set(pricing.TotalBZZ),
		GasLimit:  pricing.ApproveGas,
		GasFeeCap: new(big.Int).Set(pricing.GasFeeCap),
		GasTipCap: new(big.Int).Set(pricing.GasTipCap),
	}, fence)
	if err != nil {
		return Operation{}, err
	}
	if approved.Status != ChainOperationStatusConfirmed {
		return Operation{}, ErrStorageUnavailable
	}
	op, err = s.ChainExecutor.ExecuteTopUp(ctx, registryID, TopUpRequest{
		BatchID:        id,
		AmountPerChunk: new(big.Int).Set(pricing.AmountPerChunk),
		GasLimit:       pricing.TopUpGas,
		GasFeeCap:      new(big.Int).Set(pricing.GasFeeCap),
		GasTipCap:      new(big.Int).Set(pricing.GasTipCap),
	})
	if err != nil {
		return Operation{}, err
	}
	if op.Status != ChainOperationStatusConfirmed {
		return Operation{}, ErrStorageUnavailable
	}
	target := s.storageNow().Add(time.Duration(req.Days) * 24 * time.Hour)
	if err := s.Store.ExtendStampBatchExpiry(ctx, registryID, id, target); err != nil {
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

// CreateRepository explicitly creates a repository index entry. Management uses
// the registry's default batch and performs no chain write. Dedicated re-prices,
// buys an owned immutable batch through the durable executor, persists the
// batch, and only then writes the index entry. Admin and maintainer may create;
// writer and reader may not.
func (s *Service) CreateRepository(ctx context.Context, userID, registryID int64, req RepositoryCreateRequest) (repo Repository, err error) {
	reg, member, err := s.storageMembership(ctx, userID, registryID)
	if err != nil {
		return Repository{}, err
	}
	if member.Role != RoleAdmin && member.Role != RoleMaintainer {
		return Repository{}, ErrStorageForbidden
	}
	if !spec.IsValidRepoName(req.Name) || !validRepositoryMode(req.Mode) {
		return Repository{}, ErrStorageInvalid
	}
	if s.RepoIndex == nil || isNilDependency(s.Store) {
		return Repository{}, ErrStorageNotConfigured
	}
	now := s.storageNow()

	// Both modes write the repo index through the registry's default
	// (management) batch, so validate it BEFORE any dedicated purchase can
	// spend owner funds.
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
		batch := managementBatch
		batchHex := hex.EncodeToString(batch[:])
		exists, err := s.RepoIndex.HasRepo(ctx, reg, req.Name)
		if err != nil {
			return Repository{}, ErrStorageUnavailable
		}
		if !exists {
			if err := s.RepoIndex.EnsureRepo(ctx, reg, req.Name, spec.RepoIndexStampManagement); err != nil {
				return Repository{}, ErrStorageUnavailable
			}
		}
		return Repository{Name: req.Name, Mode: req.Mode, BatchID: &batchHex, TagCount: 0, CreatedAt: now}, nil
	case "dedicated":
		if req.SizeBytes <= 0 || req.DurationDays <= 0 || (req.Redundancy != "none" && req.Redundancy != "medium") {
			return Repository{}, ErrStorageInvalid
		}
	}

	key := "repo\x00" + strconv.FormatInt(registryID, 10) + "\x00" + req.Name
	call, leader := s.repoCall(key)
	if !leader {
		return call.repo, call.err
	}
	defer func() { s.finishRepoCall(key, call, repo, err) }()
	s.storageWriteMu.Lock()
	defer s.storageWriteMu.Unlock()

	exists, err := s.RepoIndex.HasRepo(ctx, reg, req.Name)
	if err != nil {
		return Repository{}, ErrStorageUnavailable
	}
	if exists {
		return Repository{}, ErrStorageConflict
	}
	batchHex, err := s.buyDedicatedRepositoryBatch(ctx, reg, req)
	if err != nil {
		return Repository{}, err
	}
	if err := s.RepoIndex.EnsureRepo(ctx, reg, req.Name, batchHex); err != nil {
		return Repository{}, ErrStorageUnavailable
	}
	return Repository{Name: req.Name, Mode: "dedicated", BatchID: &batchHex, TagCount: 0, CreatedAt: now}, nil
}

type storageRepoCall struct {
	done chan struct{}
	repo Repository
	err  error
}

func (s *Service) repoCall(key string) (*storageRepoCall, bool) {
	call := &storageRepoCall{done: make(chan struct{})}
	actual, loaded := s.repoCalls.LoadOrStore(key, call)
	if !loaded {
		return call, true
	}
	existing := actual.(*storageRepoCall)
	<-existing.done
	return existing, false
}

func (s *Service) finishRepoCall(key string, call *storageRepoCall, repo Repository, err error) {
	call.repo, call.err = repo, err
	s.repoCalls.Delete(key)
	close(call.done)
}

func (s *Service) buyDedicatedRepositoryBatch(ctx context.Context, reg Registry, req RepositoryCreateRequest) (string, error) {
	if s.Quotes == nil || s.ChainExecutor == nil || isNilDependency(s.Store) || !common.IsHexAddress(reg.FeedOwnerAddress) {
		return "", ErrStorageNotConfigured
	}
	owner := common.HexToAddress(reg.FeedOwnerAddress)
	priced, err := s.Quotes.Quote(ctx, owner, RegistryQuoteInputs{
		SizeBytes: uint64(req.SizeBytes), DurationDays: uint64(req.DurationDays), Redundancy: req.Redundancy,
	})
	if err != nil {
		return "", ErrStorageUnavailable
	}
	q := priced.Quote
	if q.Depth < 17 || q.Depth > 40 || q.InitialBalancePerChunk == nil || q.InitialBalancePerChunk.Sign() <= 0 ||
		q.TotalBZZ == nil || q.TotalBZZ.Sign() <= 0 || q.NativeGasCost == nil || q.NativeGasCost.Sign() < 0 ||
		q.ApproveGas == 0 || q.CreateGas == 0 || priced.GasFeeCap == nil || priced.GasFeeCap.Sign() <= 0 ||
		priced.GasTipCap == nil || priced.GasTipCap.Sign() <= 0 || q.ValidUntil.IsZero() || !q.ValidUntil.After(s.storageNow()) {
		return "", ErrStorageUnavailable
	}
	if s.Funding != nil {
		balances, err := s.Funding.Balances(ctx, owner)
		if err != nil || balances.BZZ == nil || balances.Native == nil ||
			balances.BZZ.Cmp(q.TotalBZZ) < 0 || balances.Native.Cmp(q.NativeGasCost) < 0 {
			return "", ErrStorageUnavailable
		}
	}
	if _, err := s.ChainExecutor.ExecuteApprove(ctx, reg.ID, ChainOperationKindBuy, ApproveRequest{
		Spender: s.ChainExecutor.postageContract, Amount: new(big.Int).Set(q.TotalBZZ),
		GasLimit: q.ApproveGas, GasFeeCap: new(big.Int).Set(priced.GasFeeCap), GasTipCap: new(big.Int).Set(priced.GasTipCap),
	}); err != nil {
		return "", err
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", ErrStorageUnavailable
	}
	_, created, err := s.ChainExecutor.ExecuteCreateBatch(ctx, reg.ID, CreateBatchRequest{
		Owner: owner, InitialBalance: new(big.Int).Set(q.InitialBalancePerChunk),
		Depth: q.Depth, BucketDepth: chainpkg.BucketDepth, BatchNonce: nonce, Immutable: true,
		GasLimit: q.CreateGas, GasFeeCap: new(big.Int).Set(priced.GasFeeCap), GasTipCap: new(big.Int).Set(priced.GasTipCap),
	})
	if err != nil {
		return "", err
	}
	if created == nil || created.Owner != owner || created.Depth != q.Depth ||
		created.BucketDepth != chainpkg.BucketDepth || !created.Immutable || created.BatchID == ([32]byte{}) {
		return "", ErrStorageUnavailable
	}
	if err := s.Store.InsertStampBatch(ctx, reg.ID, created, s.storageNow()); err != nil {
		return "", ErrStorageUnavailable
	}
	return hex.EncodeToString(created.BatchID[:]), nil
}
