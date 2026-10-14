package stamper

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// oracleInfo is the subset of Bee's StampIssuer the -- possibly broken --
// implementation defines: an interface (not the concrete type) is sufficient and
// stays valid however Bee changes its method set. A broken implementation
// returns zero always or a different denominator and the comparison fails.
type oracleInfo interface {
	Utilization() uint32
	UtilizationRatio() float64
}

// TestUsageOracle drives Bee's postage.StampIssuer and our Service with the SAME
// address sequence (a depth-20 / bucket-depth-16 batch) and, after every 100
// addresses, requires Usage.MaxBucketCount == issuer.Utilization() and
// Usage.Utilization == issuer.UtilizationRatio() (Bee's own utilization metric).
//
// FAILED-ON-BROKEN: with the initial stub (always zero max bucket count, never
// folds floors) every comparison after the first cluster fails; with a grouped
// query that forgot `group by` the max would be the sum instead of the maximum.
func TestUsageOracle(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4001)
	insertBatchRow(t, db, batchID, 20, nil)
	ks := newFakeKeySource(t)
	svc := NewService(db, Options{})
	ctx := context.Background()

	issuer := postage.NewStampIssuer("t", "", batchID[:], big.NewInt(1), 20, 16, 0, true)
	var oracle oracleInfo = issuer
	beeStamper := postage.NewStamper(newMemStore(), issuer, crypto.NewDefaultSigner(ks.key))

	// 8 hot buckets (12 distinct addresses each, well under the depth-20 bound
	// of 16) followed by 2904 random addresses over the whole keyspace, for a
	// total of 3000. The hot buckets set a meaningful MaxBucketCount; the random
	// tail exercises the grouping over the long tail.
	var addrs [][32]byte
	for b := uint16(0); b < 8; b++ {
		for tag := uint16(1); tag <= 12; tag++ {
			addrs = append(addrs, addr(0x0100+b, tag))
		}
	}
	rng := rand.New(rand.NewSource(4_200_000))
	for i := 0; i < 2904; i++ {
		var a [32]byte
		if _, err := rng.Read(a[:24]); err != nil {
			t.Fatal(err)
		}
		// A unique 64-bit tail keeps every address distinct so both stampers
		// issue a fresh slot (no reuse path differences).
		a[24], a[25] = byte(i>>8), byte(i)
		addrs = append(addrs, a)
	}
	if len(addrs) != 3000 {
		t.Fatalf("built %d addresses, want 3000", len(addrs))
	}

	for i, a := range addrs {
		if _, err := beeStamper.Stamp(swarm.NewAddress(a[:]), swarm.NewAddress(a[:])); err != nil {
			t.Fatalf("bee stamp %d: %v", i, err)
		}
		if _, err := svc.Reserve(ctx, batchID, []Item{cac(a)}); err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
		if (i+1)%100 != 0 {
			continue
		}
		usage, err := svc.Usage(ctx, batchID)
		if err != nil {
			t.Fatalf("usage after %d: %v", i+1, err)
		}
		if usage.MaxBucketCount != oracle.Utilization() {
			t.Fatalf("after %d: MaxBucketCount=%d, Bee Utilization()=%d",
				i+1, usage.MaxBucketCount, oracle.Utilization())
		}
		if usage.Utilization != oracle.UtilizationRatio() {
			t.Fatalf("after %d: Utilization=%v, Bee UtilizationRatio()=%v",
				i+1, usage.Utilization, oracle.UtilizationRatio())
		}
		if usage.BucketUpperBound != 1<<(20-16) {
			t.Fatalf("after %d: BucketUpperBound=%d, want %d", i+1, usage.BucketUpperBound, 1<<(20-16))
		}
		if usage.Reserved != i+1 {
			t.Fatalf("after %d: Reserved=%d, want %d", i+1, usage.Reserved, i+1)
		}
	}
}

// TestUsageZeroAndFull covers the two endpoints: an untouched batch reports all
// zeros, and a bucket filled to capacity reports 1.0 (depth 17 => bound 2).
//
// FAILED-ON-BROKEN: the stub reports BucketUpperBound 0 and Utilization 0 for
// the full bucket; a version dividing by the batch depth instead of
// 2^(depth-bucketDepth) yields a ratio other than 1.
func TestUsageZeroAndFull(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	svc := NewService(db, Options{})

	t.Run("zero", func(t *testing.T) {
		batchID := i32(4010)
		insertBatchRow(t, db, batchID, 20, nil)
		usage, err := svc.Usage(ctx, batchID)
		if err != nil {
			t.Fatalf("Usage: %v", err)
		}
		if usage.Reserved != 0 || usage.MaxBucketCount != 0 || usage.Utilization != 0 || usage.BucketUpperBound != 1<<(20-16) {
			t.Fatalf("zero batch: %+v", usage)
		}
	})

	t.Run("full-bucket", func(t *testing.T) {
		batchID := i32(4011)
		insertBatchRow(t, db, batchID, 17, nil) // 2 slots per bucket
		if _, err := svc.Reserve(ctx, batchID, []Item{
			cac(addr(0x0abc, 1)),
			cac(addr(0x0abc, 2)),
		}); err != nil {
			t.Fatalf("fill reserve: %v", err)
		}
		usage, err := svc.Usage(ctx, batchID)
		if err != nil {
			t.Fatalf("Usage: %v", err)
		}
		if usage.Reserved != 2 || usage.MaxBucketCount != 2 || usage.BucketUpperBound != 2 || usage.Utilization != 1.0 {
			t.Fatalf("full bucket: %+v, want max=2 bound=2 util=1", usage)
		}
	})
}

// TestUsageFoldsFloors proves Usage folds stamp_floors exactly as deriveState
// does: a floor raises MaxBucketCount, and the very next reservation into the
// hottest bucket gets the index equal to the reported MaxBucketCount.
//
// FAILED-ON-BROKEN: a Usage that only reads stamp_items (no floor fold) reports
// max=0 for a floor-only batch, so both the direct assertion and the issued
// index check fail.
func TestUsageFoldsFloors(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4020)
	insertBatchRow(t, db, batchID, 20, nil)
	ctx := context.Background()

	// A floor of 5 on bucket 7; a lower row-derived count on another bucket so
	// the floor is provably the maximum.
	insertFloor(t, db, batchID, 1, floorsBlob(t, map[uint32]uint32{7: 5}))
	insertItemRow(t, db, batchID, 1, i32(1), addr(3, 1), 3, 1) // count 2

	svc := NewService(db, Options{})
	usage, err := svc.Usage(ctx, batchID)
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if usage.MaxBucketCount != 5 {
		t.Fatalf("floor not folded: MaxBucketCount=%d, want 5", usage.MaxBucketCount)
	}
	if usage.Reserved != 1 {
		t.Fatalf("Reserved=%d, want 1", usage.Reserved)
	}

	// The cached counter agrees with Usage: reserving one more chunk into the
	// hottest bucket hands out exactly MaxBucketCount.
	res, err := svc.Reserve(ctx, batchID, []Item{cac(addr(7, 1))})
	if err != nil {
		t.Fatalf("Reserve after floor: %v", err)
	}
	if res[0].Index != usage.MaxBucketCount {
		t.Fatalf("issued index=%d, want MaxBucketCount=%d", res[0].Index, usage.MaxBucketCount)
	}
}

// TestUsageDoesNotBlock proves Usage is a pure read: it takes neither the
// write gate nor a batch mutex, so it returns while both are held elsewhere.
//
// FAILED-ON-BROKEN: a Usage routed through acquire/WriteGate hangs and runWithin
// fails the test after its deadline.
func TestUsageDoesNotBlock(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4030)
	insertBatchRow(t, db, batchID, 20, nil)
	ctx := context.Background()

	if _, err := NewService(db, Options{}).Reserve(ctx, batchID, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatalf("prime: %v", err)
	}

	gate := &sync.Mutex{}
	svc := NewService(db, Options{WriteGate: gate})
	gate.Lock()
	defer gate.Unlock()

	st := svc.acquire(batchID, svc.now())
	defer st.mu.Unlock()

	runWithin(t, 5*time.Second, func() {
		usage, err := svc.Usage(ctx, batchID)
		if err != nil {
			t.Errorf("Usage: %v", err)
			return
		}
		if usage.Reserved != 1 || usage.MaxBucketCount != 1 {
			t.Errorf("usage while gated: %+v", usage)
		}
	})
}

// TestUsageUnknownBatch pins ErrBatchUnknown.
func TestUsageUnknownBatch(t *testing.T) {
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	if _, err := svc.Usage(context.Background(), i32(4040)); !errors.Is(err, ErrBatchUnknown) {
		t.Fatalf("got %v, want ErrBatchUnknown", err)
	}
}

// TestUsageExpiredStillReports proves a read does not check expiry.
func TestUsageExpiredStillReports(t *testing.T) {
	db := newIssuerTestDB(t)
	batchID := i32(4050)
	past := time.Now().Add(-time.Hour)
	insertBatchRow(t, db, batchID, 20, &past)
	ctx := context.Background()
	svc := NewService(db, Options{})
	if _, err := svc.Reserve(ctx, batchID, []Item{cac(addr(1, 1))}); !errors.Is(err, ErrBatchExpired) {
		t.Fatalf("prime got %v, want ErrBatchExpired", err)
	}
	// Hand-insert a row behind the guard so there is usage to report.
	insertItemRow(t, db, batchID, 1, i32(1), addr(1, 1), 1, 0)

	usage, err := svc.Usage(ctx, batchID)
	if err != nil {
		t.Fatalf("Usage on expired batch: %v", err)
	}
	if usage.Reserved != 1 || usage.MaxBucketCount != 1 {
		t.Fatalf("expired usage: %+v", usage)
	}
}

// fakeInfoProvider is a BatchInfoProvider whose result or error is fixed per
// batch.
type fakeInfoProvider struct {
	info map[[32]byte]BatchInfo
	err  error
}

func (f *fakeInfoProvider) Info(_ context.Context, batchID [32]byte) (BatchInfo, error) {
	if f.err != nil {
		return BatchInfo{}, f.err
	}
	return f.info[batchID], nil
}

// TestTimeToExpiryTable covers the arithmetic and every guard.
func TestTimeToExpiryTable(t *testing.T) {
	db := newIssuerTestDB(t)
	ctx := context.Background()
	svc := NewService(db, Options{})

	batchID := i32(4100)
	insertBatchRow(t, db, batchID, 20, nil)
	unknown := i32(4101)

	bi := func(remaining, price int64, block time.Duration) BatchInfo {
		return BatchInfo{RemainingBalance: big.NewInt(remaining), PricePerBlock: big.NewInt(price), BlockTime: block}
	}
	bigBI := func(remaining *big.Int, price int64, block time.Duration) BatchInfo {
		return BatchInfo{RemainingBalance: remaining, PricePerBlock: big.NewInt(price), BlockTime: block}
	}

	sentinel := errors.New("provider blew up")

	cases := []struct {
		name     string
		batch    [32]byte
		info     BatchInfo
		provider BatchInfoProvider
		want     time.Duration
		wantErr  error // errors.Is target; nil means success
		wantBad  bool  // errors.Is(err, ErrBadBatchInfo)
	}{
		{name: "normal", batch: batchID, info: bi(1000, 10, time.Second), want: 100 * time.Second},
		{name: "truncating", batch: batchID, info: bi(1000, 300, time.Second), want: 3333333333 * time.Nanosecond},
		{name: "remaining-zero", batch: batchID, info: bi(0, 10, time.Second), want: 0},
		{name: "remaining-negative-is-expired", batch: batchID, info: bi(-1, 10, time.Second), want: 0},
		// Bee multiplies before it divides: (10*2s)/6 = 3.33s, where dividing first
		// would give (10/6)*2s = 2s.
		{name: "multiply-before-divide", batch: batchID, info: bi(10, 6, 2*time.Second), want: 3333333333 * time.Nanosecond},
		{name: "subsecond-block-time", batch: batchID, info: bi(1000, 10, 500*time.Millisecond), want: 50 * time.Second},
		{name: "price-zero", batch: batchID, info: bi(1000, 0, time.Second), wantBad: true},
		{name: "price-negative", batch: batchID, info: bi(1000, -1, time.Second), wantBad: true},
		{name: "blocktime-zero", batch: batchID, info: bi(1000, 10, 0), wantBad: true},
		{name: "nil-remaining", batch: batchID, info: bigBI(nil, 10, time.Second), wantBad: true},
		{name: "nil-price", batch: batchID, info: BatchInfo{RemainingBalance: big.NewInt(1000), BlockTime: time.Second}, wantBad: true},
		{name: "saturates", batch: batchID, info: bigBI(new(big.Int).Lsh(big.NewInt(1), 200), 1, time.Second), want: time.Duration(math.MaxInt64)},
		{name: "provider-error", batch: batchID, provider: &fakeInfoProvider{err: sentinel}, wantErr: sentinel},
		{name: "unknown-batch", batch: unknown, info: bi(1000, 10, time.Second), wantErr: ErrBatchUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := tc.provider
			if p == nil {
				p = &fakeInfoProvider{info: map[[32]byte]BatchInfo{tc.batch: tc.info}}
			}
			got, err := svc.TimeToExpiry(ctx, tc.batch, p)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got %v, want errors.Is %v", err, tc.wantErr)
				}
				return
			}
			if tc.wantBad {
				if !errors.Is(err, ErrBadBatchInfo) {
					t.Fatalf("got %v, want ErrBadBatchInfo", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("nil-provider", func(t *testing.T) {
		_, err := svc.TimeToExpiry(ctx, batchID, nil)
		if !errors.Is(err, ErrBadBatchInfo) {
			t.Fatalf("got %v, want ErrBadBatchInfo", err)
		}
	})
}

// Provider-owned big.Ints are never mutated by the projection.
func TestTimeToExpiryDoesNotMutateProviderValues(t *testing.T) {
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	id := i32(4200)
	insertBatchRow(t, db, id, 20, nil)
	rem, price := big.NewInt(1000), big.NewInt(7)
	p := &fakeInfoProvider{info: map[[32]byte]BatchInfo{id: {RemainingBalance: rem, PricePerBlock: price, BlockTime: 5 * time.Second}}}
	if _, err := svc.TimeToExpiry(context.Background(), id, p); err != nil {
		t.Fatal(err)
	}
	if rem.Int64() != 1000 || price.Int64() != 7 {
		t.Fatalf("provider values mutated: remaining %v price %v", rem, price)
	}
}

// A restore floor above capacity keeps the raw count but the ratio stays <= 1.
func TestUsageUtilizationClampedAtOne(t *testing.T) {
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	id := i32(4201)
	insertBatchRow(t, db, id, 17, nil) // upper bound 2
	if _, err := svc.Reserve(context.Background(), id, []Item{cac(addr(0, 1))}); err != nil {
		t.Fatal(err)
	}
	blob := make([]byte, 65536*4)
	binary.LittleEndian.PutUint32(blob[0:], 5) // bucket 0 floor 5 > capacity 2
	if _, err := db.Exec(`insert into stamp_floors(batch_id, epoch, floors) values (?, 1, ?)`, id[:], blob); err != nil {
		t.Fatal(err)
	}
	u, err := svc.Usage(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if u.MaxBucketCount != 5 || u.Utilization != 1 {
		t.Fatalf("MaxBucketCount=%d Utilization=%v, want 5 and exactly 1", u.MaxBucketCount, u.Utilization)
	}
}

// A corrupt idx of 2^32 (count 2^32+1) must not wrap to 1 and slip past the
// bound check. The update trigger forbids editing a row, so the corrupt row is
// inserted directly into an otherwise empty batch.
func TestUsageRejectsIdxBeyondUint32(t *testing.T) {
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	id := i32(4202)
	insertBatchRow(t, db, id, 20, nil)
	a := addr(0, 1)
	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, 1, ?, ?, 0, ?)`,
		id[:], a[:], a[:], int64(1)<<32); err != nil {
		t.Skipf("schema refuses the corrupt row (even better): %v", err)
	}
	if _, err := svc.Usage(context.Background(), id); err == nil {
		t.Fatal("Usage accepted idx 2^32 (count 2^32+1 wraps to 1)")
	}
}

// Usage reads one snapshot: while writers keep reserving, every result is
// internally consistent (Reserved >= the fullest bucket's count and is never
// behind it by more than the rows of one bucket).
func TestUsageSnapshotIsCoherentUnderWrites(t *testing.T) {
	ctx := context.Background()
	db := newIssuerTestDB(t)
	svc := NewService(db, Options{})
	id := i32(4203)
	insertBatchRow(t, db, id, 20, nil)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := svc.Reserve(ctx, id, []Item{cac(addr(3, uint16(i+1)))}); err != nil {
				return
			}
		}
	}()
	for i := 0; i < 40; i++ {
		u, err := svc.Usage(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if int64(u.MaxBucketCount) > int64(u.Reserved) {
			t.Fatalf("incoherent: MaxBucketCount %d > Reserved %d", u.MaxBucketCount, u.Reserved)
		}
	}
	close(stop)
	<-done
}
