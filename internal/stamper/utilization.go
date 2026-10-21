package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/big"
	"time"
)

// ErrBadBatchInfo marks a BatchInfoProvider result that cannot drive the expiry
// arithmetic: a nil provider, a nil balance or price, a non-positive price, a
// non-positive block time, or a negative remaining balance.
var ErrBadBatchInfo = errors.New("stamper: bad batch info")

// Usage is a read-only snapshot of a batch's reservation state for a dashboard.
// It mirrors Bee's StampIssuer utilisation metric.
type Usage struct {
	// Reserved is the number of rows in stamp_items (reused IDs are one row).
	Reserved int
	// MaxBucketCount is the count of the fullest bucket: max over buckets of
	// max(idx)+1, with every stamp_floors epoch folded in, exactly as
	// deriveState computes it. Bee's StampIssuer.Utilization().
	MaxBucketCount uint32
	// BucketUpperBound is 1<<(depth-bucketDepth), the capacity of one bucket.
	BucketUpperBound uint32
	// Utilization is MaxBucketCount/BucketUpperBound (Bee's UtilizationRatio),
	// clamped to 1 because a restore floor can exceed capacity, and 0 when
	// depth < bucketDepth.
	Utilization float64
}

// Usage reports a batch's reservation state. It is a dashboard read: it takes
// neither the per-batch mutex nor the write gate, never loads the byID map, and
// computes the bucket counters with one grouped query folded with the floors.
// An expired batch still reports usage; reads do not check expiry. An unknown
// batch is ErrBatchUnknown.
func (s *Service) Usage(ctx context.Context, batchID [32]byte) (Usage, error) {
	// One read transaction: the batch row, the grouped counts and the floors come
	// from a single consistent state. In WAL mode this does not block writers; in
	// the default rollback-journal mode a writer's commit waits for the scan.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Usage{}, err
	}
	defer tx.Rollback()

	var depth, bucketDepth int
	err = tx.QueryRowContext(ctx,
		`select depth, bucket_depth from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&depth, &bucketDepth)
	if errors.Is(err, sql.ErrNoRows) {
		return Usage{}, ErrBatchUnknown
	}
	if err != nil {
		return Usage{}, err
	}

	// Validate before shifting or allocating: a corrupt row must be an error,
	// never a panic or a huge allocation.
	if bucketDepth < 1 || bucketDepth > 32 || depth < 1 || depth > 64 {
		return Usage{}, fmt.Errorf("stamper: batch %x: implausible depth %d / bucket depth %d", batchID, depth, bucketDepth)
	}

	// Bee's bucket depth is at most the batch depth for every valid batch (the
	// schema pins bucket_depth to 16 and depth to 17..40). Guard the shift
	// anyway so a corrupt row can never panic; an inverted pair yields a zero
	// upper bound and a zero ratio, matching Bee's UtilizationRatio.
	var upper uint32
	if depth >= bucketDepth {
		upper = uint32(1) << (depth - bucketDepth)
	}

	counts := make([]uint32, 1<<uint(bucketDepth))
	rows, err := tx.QueryContext(ctx,
		`select bucket, max(idx)+1, count(*) from stamp_items where batch_id = ? group by bucket`, batchID[:])
	if err != nil {
		return Usage{}, err
	}
	defer rows.Close()
	var reserved int64
	for rows.Next() {
		var bucket, count, n int64
		if err := rows.Scan(&bucket, &count, &n); err != nil {
			return Usage{}, err
		}
		if bucket < 0 || bucket >= int64(len(counts)) {
			return Usage{}, fmt.Errorf("stamper: batch %x: stored bucket %d out of range", batchID, bucket)
		}
		// Compare in int64 first: a corrupt 2^32+1 must not wrap to 1.
		if count < 1 || count > math.MaxUint32 || (upper > 0 && count > int64(upper)) {
			return Usage{}, fmt.Errorf("stamper: batch %x: stored idx out of range (count %d, upper bound %d)", batchID, count, upper)
		}
		counts[uint32(bucket)] = uint32(count)
		reserved += n
	}
	if err := rows.Err(); err != nil {
		return Usage{}, err
	}

	if err := rows.Close(); err != nil {
		return Usage{}, err
	}
	if _, err := foldBucketFloors(ctx, tx, batchID, counts); err != nil {
		return Usage{}, err
	}

	var max uint32
	for _, c := range counts {
		if c > max {
			max = c
		}
	}
	u := Usage{Reserved: int(reserved), MaxBucketCount: max, BucketUpperBound: upper}
	if upper > 0 {
		// A restore floor may legitimately exceed capacity (Bee's own issuer can
		// not), so the raw MaxBucketCount is kept but the ratio is clamped to 1.
		u.Utilization = math.Min(1, float64(max)/float64(upper))
	}
	return u, nil
}

// RemainingBalance normalises a postage batch balance at a chain head:
//
//	normalisedBalance - (currentBlock-lastUpdatedBlock)*lastPrice
//
// The postage contract stores a balance normalised to lastUpdatedBlock; the
// effective balance at currentBlock is what can still pay for future blocks. A
// spend at or above the stored balance saturates at zero (an expired batch is a
// normal chain outcome, never a negative balance). Nil, negative, zero-price,
// or future/corrupt block inputs are ErrBadBatchInfo (never a panic). Inputs
// are never mutated and the result is always a fresh value.
func RemainingBalance(normalisedBalance, lastPrice *big.Int, currentBlock, lastUpdatedBlock uint64) (*big.Int, error) {
	if normalisedBalance == nil || lastPrice == nil {
		return nil, ErrBadBatchInfo
	}
	if normalisedBalance.Sign() < 0 || lastPrice.Sign() <= 0 {
		return nil, ErrBadBatchInfo
	}
	if lastUpdatedBlock > currentBlock {
		return nil, ErrBadBatchInfo
	}
	elapsed := new(big.Int).SetUint64(currentBlock - lastUpdatedBlock)
	spend := new(big.Int).Mul(elapsed, lastPrice)
	if spend.Cmp(normalisedBalance) >= 0 {
		return new(big.Int), nil
	}
	return new(big.Int).Sub(new(big.Int).Set(normalisedBalance), spend), nil
}

// BatchInfo is the chain-derived economics of a batch needed to project when it
// runs dry. The provider belongs to Phase 4; here it is only an interface.
type BatchInfo struct {
	// RemainingBalance is the effective remaining balance. When CurrentBlock and
	// LastUpdatedBlock are set, TimeToExpiry normalises this raw contract value
	// with RemainingBalance before projecting.
	RemainingBalance *big.Int
	PricePerBlock    *big.Int
	BlockTime        time.Duration
	// CurrentBlock / LastUpdatedBlock are optional chain head data. Both zero
	// means the caller already supplied an effective RemainingBalance.
	CurrentBlock     uint64
	LastUpdatedBlock uint64
	// Normalise requests normalisation when both block fields are meaningful;
	// a batch last updated at block zero needs this explicit intent.
	Normalise bool
}

// BatchInfoProvider reads a batch's current balance and price. Info errors are
// wrapped and returned by TimeToExpiry.
type BatchInfoProvider interface {
	Info(ctx context.Context, batchID [32]byte) (BatchInfo, error)
}

// TimeToExpiry projects how long a batch lasts: remaining*blockTime/price, all in
// big.Int so a huge balance can never overflow mid-way. It multiplies before it
// divides, as Bee's estimateBatchTTL does, but in nanoseconds rather than whole
// seconds, so a sub-second block time is not truncated to zero. The final
// division truncates.
//
// Rules: a nil provider, a nil balance or price, a non-positive price, a
// non-positive block time is ErrBadBatchInfo (never a panic or a divide by
// zero). A zero or negative remaining balance is 0: an expired batch is a
// normal chain outcome, not a broken provider. The batch must exist in the DB, else ErrBatchUnknown. A result above
// math.MaxInt64 nanoseconds SATURATES to time.Duration(math.MaxInt64) rather
// than wrapping negative.
func (s *Service) TimeToExpiry(ctx context.Context, batchID [32]byte, p BatchInfoProvider) (time.Duration, error) {
	if p == nil {
		return 0, ErrBadBatchInfo
	}
	var exists int
	if err := s.db.QueryRowContext(ctx,
		`select count(*) from stamp_batches where batch_id = ?`, batchID[:]).Scan(&exists); err != nil {
		return 0, err
	}
	if exists == 0 {
		return 0, ErrBatchUnknown
	}

	info, err := p.Info(ctx, batchID)
	if err != nil {
		return 0, fmt.Errorf("stamper: batch %x: time to expiry: batch info: %w", batchID, err)
	}
	if info.RemainingBalance == nil || info.PricePerBlock == nil {
		return 0, ErrBadBatchInfo
	}
	if info.PricePerBlock.Sign() <= 0 || info.BlockTime <= 0 {
		return 0, ErrBadBatchInfo
	}
	remaining := info.RemainingBalance
	if info.Normalise {
		var err error
		remaining, err = RemainingBalance(info.RemainingBalance, info.PricePerBlock, info.CurrentBlock, info.LastUpdatedBlock)
		if err != nil {
			return 0, err
		}
	}
	if remaining.Sign() <= 0 {
		return 0, nil
	}

	nanos := new(big.Int).Mul(remaining, big.NewInt(int64(info.BlockTime)))
	nanos.Quo(nanos, info.PricePerBlock)
	// nanos is non-negative, so IsInt64 is exactly "fits in a time.Duration".
	if !nanos.IsInt64() {
		return time.Duration(math.MaxInt64), nil
	}
	return time.Duration(nanos.Int64()), nil
}
