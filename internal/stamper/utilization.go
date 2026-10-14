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
	// Utilization is MaxBucketCount/BucketUpperBound, Bee's UtilizationRatio,
	// and is 0 when depth < bucketDepth (an impossible schema state).
	Utilization float64
}

// Usage reports a batch's reservation state. It is a dashboard read: it takes
// neither the per-batch mutex nor the write gate, never loads the byID map, and
// computes the bucket counters with one grouped query folded with the floors.
// An expired batch still reports usage; reads do not check expiry. An unknown
// batch is ErrBatchUnknown.
func (s *Service) Usage(ctx context.Context, batchID [32]byte) (Usage, error) {
	var depth, bucketDepth int
	err := s.db.QueryRowContext(ctx,
		`select depth, bucket_depth from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&depth, &bucketDepth)
	if errors.Is(err, sql.ErrNoRows) {
		return Usage{}, ErrBatchUnknown
	}
	if err != nil {
		return Usage{}, err
	}

	var reserved int
	if err := s.db.QueryRowContext(ctx,
		`select count(*) from stamp_items where batch_id = ?`, batchID[:]).Scan(&reserved); err != nil {
		return Usage{}, err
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
	rows, err := s.db.QueryContext(ctx,
		`select bucket, max(idx)+1 from stamp_items where batch_id = ? group by bucket`, batchID[:])
	if err != nil {
		return Usage{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var bucket, count int64
		if err := rows.Scan(&bucket, &count); err != nil {
			return Usage{}, err
		}
		if bucket < 0 || bucket >= int64(len(counts)) {
			return Usage{}, fmt.Errorf("stamper: batch %x: stored bucket %d out of range", batchID, bucket)
		}
		if count < 1 || (upper > 0 && uint32(count) > upper) {
			return Usage{}, fmt.Errorf("stamper: batch %x: stored idx out of range (count %d, upper bound %d)", batchID, count, upper)
		}
		counts[uint32(bucket)] = uint32(count)
	}
	if err := rows.Err(); err != nil {
		return Usage{}, err
	}

	if _, err := foldBucketFloors(ctx, s.db, batchID, counts); err != nil {
		return Usage{}, err
	}

	var max uint32
	for _, c := range counts {
		if c > max {
			max = c
		}
	}
	u := Usage{Reserved: reserved, MaxBucketCount: max, BucketUpperBound: upper}
	if upper > 0 {
		u.Utilization = float64(max) / float64(upper)
	}
	return u, nil
}

// BatchInfo is the chain-derived economics of a batch needed to project when it
// runs dry. The provider belongs to Phase 4; here it is only an interface.
type BatchInfo struct {
	RemainingBalance *big.Int
	PricePerBlock    *big.Int
	BlockTime        time.Duration
}

// BatchInfoProvider reads a batch's current balance and price. Info errors are
// wrapped and returned by TimeToExpiry.
type BatchInfoProvider interface {
	Info(ctx context.Context, batchID [32]byte) (BatchInfo, error)
}

// TimeToExpiry projects how long a batch lasts: remaining/price*blockTime, all in
// big.Int so a huge balance can never overflow a uint64 mid-way. The division
// truncates (Bee's own formula), so the projection is a slight under-estimate.
//
// Rules: a nil provider, a nil balance or price, a non-positive price, a
// non-positive block time or a negative balance is ErrBadBatchInfo (never a
// panic or a divide by zero). A zero remaining balance is 0 (expired, nil
// error). The batch must exist in the DB, else ErrBatchUnknown. A result above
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
	if info.RemainingBalance.Sign() < 0 {
		return 0, ErrBadBatchInfo
	}
	if info.RemainingBalance.Sign() == 0 {
		return 0, nil
	}

	blocks := new(big.Int).Quo(info.RemainingBalance, info.PricePerBlock)
	nanos := new(big.Int).Mul(blocks, big.NewInt(int64(info.BlockTime)))
	// nanos is non-negative, so IsInt64 is exactly "fits in a time.Duration".
	if !nanos.IsInt64() {
		return time.Duration(math.MaxInt64), nil
	}
	return time.Duration(nanos.Int64()), nil
}
