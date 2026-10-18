package quote

import (
	"errors"
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/controlplane/chain"
)

var baseObserved = time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)

const baseTTL = 10 * time.Minute

func baseRequest() Request {
	return Request{
		SizeBytes:    1,
		Duration:     24 * time.Hour,
		Redundancy:   RedundancyNone,
		BlockTime:    12 * time.Second,
		GasMarginBPS: 100,
	}
}

func baseEconomics() chain.Economics {
	return chain.Economics{LastPrice: 1000, MinimumValidityBlocks: 100}
}

func baseGas() GasEstimates {
	return GasEstimates{ApproveGas: 50000, CreateGas: 200000, GasPrice: big.NewInt(1_000_000_000)}
}

func mustCalculate(t *testing.T, req Request, econ chain.Economics, gas GasEstimates, now time.Time) Quote {
	t.Helper()
	q, err := Calculate(req, econ, gas, baseObserved, now, baseTTL)
	if err != nil {
		t.Fatalf("Calculate returned error: %v", err)
	}
	return q
}

// TestCalculateNoneMapsOneChunk checks NONE overhead, depth selection, the
// strict-minimum dominated per-chunk balance, TotalBZZ, gas preservation, the
// gas-margin cost, and ValidUntil.
func TestCalculateNoneMapsOneChunk(t *testing.T) {
	q := mustCalculate(t, baseRequest(), baseEconomics(), baseGas(), baseObserved)

	if q.Depth != uint8(minSupportedDepth) {
		t.Fatalf("Depth = %d, want %d", q.Depth, minSupportedDepth)
	}
	if want := capacityAtDepth(uint8(minSupportedDepth)) * chunkPayloadBytes; q.UsableBytes != want {
		t.Fatalf("UsableBytes = %d, want %d", q.UsableBytes, want)
	}
	// blocks = ceil(24h/12s) = 7200; base = 1000*7200 = 7_200_000, which is
	// above the strict minimum 1000*100+1 = 100_001.
	if want := big.NewInt(7_200_000); q.InitialBalancePerChunk.Cmp(want) != 0 {
		t.Fatalf("InitialBalancePerChunk = %s, want %s", q.InitialBalancePerChunk, want)
	}
	wantTotal := new(big.Int).Lsh(big.NewInt(7_200_000), uint(minSupportedDepth))
	if q.TotalBZZ.Cmp(wantTotal) != 0 {
		t.Fatalf("TotalBZZ = %s, want %s", q.TotalBZZ, wantTotal)
	}
	if q.ApproveGas != 50000 || q.CreateGas != 200000 {
		t.Fatalf("gas estimates not preserved: %d/%d", q.ApproveGas, q.CreateGas)
	}
	// ceil((50000+200000)*1e9*10100/10000) = 252_500_000_000_000.
	if want := big.NewInt(252_500_000_000_000); q.NativeGasCost.Cmp(want) != 0 {
		t.Fatalf("NativeGasCost = %s, want %s", q.NativeGasCost, want)
	}
	if !q.ValidUntil.Equal(baseObserved.Add(baseTTL)) {
		t.Fatalf("ValidUntil = %s, want %s", q.ValidUntil, baseObserved.Add(baseTTL))
	}
}

// TestRequiredStampedChunks pins the erasure arithmetic for both modes.
func TestRequiredStampedChunks(t *testing.T) {
	cases := []struct {
		dataChunks uint64
		redundancy Redundancy
		want       uint64
	}{
		{1, RedundancyNone, 1},
		{95, RedundancyNone, 95},
		{1, RedundancyMedium, 2},
		{95, RedundancyMedium, 104},
		{96, RedundancyMedium, 106},
		{190, RedundancyMedium, 208},
	}
	for _, tc := range cases {
		got, err := requiredStampedChunks(tc.dataChunks, tc.redundancy)
		if err != nil {
			t.Fatalf("requiredStampedChunks(%d,%d): %v", tc.dataChunks, tc.redundancy, err)
		}
		if got != tc.want {
			t.Fatalf("requiredStampedChunks(%d,%d) = %d, want %d", tc.dataChunks, tc.redundancy, got, tc.want)
		}
	}
	if _, err := requiredStampedChunks(1, Redundancy(9)); !errors.Is(err, ErrInvalidRedundancy) {
		t.Fatalf("unknown redundancy error = %v, want ErrInvalidRedundancy", err)
	}
}

// TestCalculateMediumUsableBytes checks the reported whole data-chunk capacity
// for MEDIUM at the selected depth.
func TestCalculateMediumUsableBytes(t *testing.T) {
	req := baseRequest()
	req.Redundancy = RedundancyMedium
	q := mustCalculate(t, req, baseEconomics(), baseGas(), baseObserved)

	want := capacityAtDepth(q.Depth) * mediumDataChunks / mediumTotalChunks * chunkPayloadBytes
	if q.UsableBytes != want {
		t.Fatalf("UsableBytes = %d, want %d", q.UsableBytes, want)
	}
	if q.UsableBytes >= capacityAtDepth(q.Depth)*chunkPayloadBytes {
		t.Fatal("MEDIUM usable bytes must be smaller than raw stamped capacity")
	}
}

// TestDataChunksCeiling checks ceiling division by the chunk payload size.
func TestDataChunksCeiling(t *testing.T) {
	cases := []struct {
		size uint64
		want uint64
	}{
		{1, 1},
		{chunkPayloadBytes, 1},
		{chunkPayloadBytes + 1, 2},
		{2 * chunkPayloadBytes, 2},
		{2*chunkPayloadBytes + 1, 3},
	}
	for _, tc := range cases {
		got, err := dataChunksFor(tc.size)
		if err != nil {
			t.Fatalf("dataChunksFor(%d): %v", tc.size, err)
		}
		if got != tc.want {
			t.Fatalf("dataChunksFor(%d) = %d, want %d", tc.size, got, tc.want)
		}
	}
}

// TestCalculateDepthBoundary17 checks the exact 17/18 boundary.
func TestCalculateDepthBoundary17(t *testing.T) {
	cap17 := capacityAtDepth(uint8(minSupportedDepth))
	floor := cap17 * chunkPayloadBytes

	at := baseRequest()
	at.SizeBytes = floor
	if q := mustCalculate(t, at, baseEconomics(), baseGas(), baseObserved); q.Depth != 17 {
		t.Fatalf("at floor Depth = %d, want 17", q.Depth)
	}
	over := baseRequest()
	over.SizeBytes = floor + 1
	if q := mustCalculate(t, over, baseEconomics(), baseGas(), baseObserved); q.Depth != 18 {
		t.Fatalf("one byte over floor Depth = %d, want 18", q.Depth)
	}
}

// TestCalculateDepthBoundary40 checks the exact 40/41 boundary.
func TestCalculateDepthBoundary40(t *testing.T) {
	cap40 := capacityAtDepth(uint8(maxSupportedDepth))
	req := baseRequest()
	req.SizeBytes = cap40 * chunkPayloadBytes
	if q := mustCalculate(t, req, baseEconomics(), baseGas(), baseObserved); q.Depth != 40 {
		t.Fatalf("at cap40 Depth = %d, want 40", q.Depth)
	}
	req.SizeBytes = cap40*chunkPayloadBytes + 1
	if _, err := Calculate(req, baseEconomics(), baseGas(), baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("one byte over cap40 error = %v, want ErrCapacityExceeded", err)
	}
}

// TestCalculateCeilBlocks checks ceiling division for the block count.
func TestCalculateCeilBlocks(t *testing.T) {
	econ := chain.Economics{LastPrice: 1000, MinimumValidityBlocks: 0}
	cases := []struct {
		duration time.Duration
		want     int64
	}{
		{24 * time.Second, 2}, // exact
		{25 * time.Second, 3}, // rounded up
		{24*time.Second + time.Nanosecond, 3},
	}
	for _, tc := range cases {
		req := baseRequest()
		req.BlockTime = 12 * time.Second
		req.Duration = tc.duration
		q := mustCalculate(t, req, econ, baseGas(), baseObserved)
		if want := big.NewInt(1000 * tc.want); q.InitialBalancePerChunk.Cmp(want) != 0 {
			t.Fatalf("duration %s InitialBalancePerChunk = %s, want %s", tc.duration, q.InitialBalancePerChunk, want)
		}
	}
}

// TestCalculateStrictMinimum checks the raise to exactly minimum*price+1.
func TestCalculateStrictMinimum(t *testing.T) {
	short := baseRequest()
	short.Duration = time.Second // 1 block, base = 1000 < minimum*price 100000
	short.BlockTime = time.Second
	raised := mustCalculate(t, short,
		chain.Economics{LastPrice: 1000, MinimumValidityBlocks: 100}, // base 1000 < min 100001
		baseGas(), baseObserved)
	if want := big.NewInt(100_001); raised.InitialBalancePerChunk.Cmp(want) != 0 {
		t.Fatalf("raised InitialBalancePerChunk = %s, want %s", raised.InitialBalancePerChunk, want)
	}

	kept := mustCalculate(t, baseRequest(),
		chain.Economics{LastPrice: 1000, MinimumValidityBlocks: 1}, // base 7_200_000 > 1001
		baseGas(), baseObserved)
	if want := big.NewInt(7_200_000); kept.InitialBalancePerChunk.Cmp(want) != 0 {
		t.Fatalf("kept InitialBalancePerChunk = %s, want %s", kept.InitialBalancePerChunk, want)
	}
}

// TestCalculateGasMargin checks the gas-margin ceiling and range rejection.
func TestCalculateGasMargin(t *testing.T) {
	// base cost with margin 100 is exactly 252_500_000_000_000.
	// margin 10000 doubles the margin-free cost (250_000*1e9*2).
	req := baseRequest()
	req.GasMarginBPS = 10000
	q := mustCalculate(t, req, baseEconomics(), baseGas(), baseObserved)
	if want := big.NewInt(500_000_000_000_000); q.NativeGasCost.Cmp(want) != 0 {
		t.Fatalf("margin 10000 NativeGasCost = %s, want %s", q.NativeGasCost, want)
	}

	req.GasMarginBPS = 1
	q = mustCalculate(t, req, baseEconomics(), baseGas(), baseObserved)
	// ceil(250000*1e9*10001/10000) = ceil(2_500_250_000_000_000_000/10000).
	want := new(big.Int).SetUint64(250_000)
	want.Mul(want, big.NewInt(1_000_000_000))
	want.Mul(want, big.NewInt(10001))
	want.Add(want, big.NewInt(9999))
	want.Div(want, big.NewInt(10000))
	if q.NativeGasCost.Cmp(want) != 0 {
		t.Fatalf("margin 1 NativeGasCost = %s, want %s", q.NativeGasCost, want)
	}

	for _, bps := range []uint32{0, 10001} {
		req := baseRequest()
		req.GasMarginBPS = bps
		if _, err := Calculate(req, baseEconomics(), baseGas(), baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrInvalidGasMargin) {
			t.Fatalf("margin %d error = %v, want ErrInvalidGasMargin", bps, err)
		}
	}
}

// TestCalculateTimeValidation checks staleness, ordering, and TTL bounds.
func TestCalculateTimeValidation(t *testing.T) {
	if _, err := Calculate(baseRequest(), baseEconomics(), baseGas(), baseObserved, baseObserved.Add(baseTTL), baseTTL); !errors.Is(err, ErrStaleEconomics) {
		t.Fatalf("now==validUntil error = %v, want ErrStaleEconomics", err)
	}
	if _, err := Calculate(baseRequest(), baseEconomics(), baseGas(), baseObserved, baseObserved.Add(baseTTL-time.Nanosecond), baseTTL); err != nil {
		t.Fatalf("now just before validUntil error = %v, want nil", err)
	}
	if _, err := Calculate(baseRequest(), baseEconomics(), baseGas(), baseObserved, baseObserved.Add(-time.Nanosecond), baseTTL); !errors.Is(err, ErrInvalidTimestamp) {
		t.Fatalf("now before observedAt error = %v, want ErrInvalidTimestamp", err)
	}
	for _, ttl := range []time.Duration{0, -time.Second} {
		if _, err := Calculate(baseRequest(), baseEconomics(), baseGas(), baseObserved, baseObserved, ttl); !errors.Is(err, ErrInvalidTTL) {
			t.Fatalf("ttl %s error = %v, want ErrInvalidTTL", ttl, err)
		}
	}
}

// unixToInternal is time's fixed offset in seconds between the Unix epoch and
// time's internal zero (Jan 1, year 1). The largest representable Unix second
// is math.MaxInt64 - unixToInternal.
const unixToInternal = int64(62135596800)

// representableMaxTime returns the largest representable time.Time. At this
// instant adding one full second cannot be represented, so time.Time.Add
// saturates the seconds field.
func representableMaxTime(t *testing.T) time.Time {
	t.Helper()
	max := time.Unix(math.MaxInt64-unixToInternal, 0)
	if !max.Add(time.Second).Equal(max) {
		t.Fatalf("representableMaxTime did not saturate: %v", max)
	}
	return max
}

// TestCalculateRejectsTimestampSaturation is the regression for Go
// time.Time.Add saturation: at the maximum representable time the seconds field
// clamps while the sub-second remainder is still added, so validUntil does not
// fall before observedAt yet the full requested TTL was not represented. The
// complete duration must be represented exactly.
func TestCalculateRejectsTimestampSaturation(t *testing.T) {
	observedAt := representableMaxTime(t)
	ttl := time.Duration(1 << 40) // positive and representable, saturates the seconds field

	q, err := Calculate(baseRequest(), baseEconomics(), baseGas(), observedAt, observedAt, ttl)
	if err != ErrInvalidTimestamp {
		t.Fatalf("error = %v, want ErrInvalidTimestamp", err)
	}
	if q != (Quote{}) {
		t.Fatalf("quote = %+v, want zero Quote", q)
	}
}

// TestCalculateRejectsInvalidInputs covers each fixed sentinel.
func TestCalculateRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		req  Request
		econ chain.Economics
		gas  GasEstimates
		want error
	}{
		{"zero size", func() Request { r := baseRequest(); r.SizeBytes = 0; return r }(), baseEconomics(), baseGas(), ErrInvalidSize},
		{"zero duration", func() Request { r := baseRequest(); r.Duration = 0; return r }(), baseEconomics(), baseGas(), ErrInvalidDuration},
		{"negative duration", func() Request { r := baseRequest(); r.Duration = -time.Second; return r }(), baseEconomics(), baseGas(), ErrInvalidDuration},
		{"zero blocktime", func() Request { r := baseRequest(); r.BlockTime = 0; return r }(), baseEconomics(), baseGas(), ErrInvalidBlockTime},
		{"unknown redundancy", func() Request { r := baseRequest(); r.Redundancy = Redundancy(7); return r }(), baseEconomics(), baseGas(), ErrInvalidRedundancy},
		{"paused", baseRequest(), chain.Economics{LastPrice: 1, Paused: true}, baseGas(), ErrPausedEconomics},
		{"zero price", baseRequest(), chain.Economics{}, baseGas(), ErrInvalidPrice},
		{"nil gas price", baseRequest(), baseEconomics(), GasEstimates{ApproveGas: 1, CreateGas: 1}, ErrInvalidGasPrice},
		{"negative gas price", baseRequest(), baseEconomics(), GasEstimates{ApproveGas: 1, CreateGas: 1, GasPrice: big.NewInt(-1)}, ErrInvalidGasPrice},
		{"zero gas price", baseRequest(), baseEconomics(), GasEstimates{ApproveGas: 1, CreateGas: 1, GasPrice: big.NewInt(0)}, ErrInvalidGasPrice},
		{"zero approve gas", baseRequest(), baseEconomics(), GasEstimates{ApproveGas: 0, CreateGas: 1, GasPrice: big.NewInt(1)}, ErrInvalidGasEstimate},
		{"zero create gas", baseRequest(), baseEconomics(), GasEstimates{ApproveGas: 1, CreateGas: 0, GasPrice: big.NewInt(1)}, ErrInvalidGasEstimate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Calculate(tc.req, tc.econ, tc.gas, baseObserved, baseObserved, baseTTL)
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestCalculateOverflow covers every checked-arithmetic overflow path.
func TestCalculateOverflow(t *testing.T) {
	blockOverflow := baseRequest()
	blockOverflow.Duration = 2 * time.Second
	blockOverflow.BlockTime = time.Second
	if _, err := Calculate(blockOverflow, chain.Economics{LastPrice: math.MaxUint64}, baseGas(), baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrOverflow) {
		t.Fatalf("per-chunk overflow error = %v, want ErrOverflow", err)
	}

	gasOverflow := baseGas()
	gasOverflow.ApproveGas = math.MaxUint64
	gasOverflow.CreateGas = 1
	if _, err := Calculate(baseRequest(), baseEconomics(), gasOverflow, baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrOverflow) {
		t.Fatalf("gas sum overflow error = %v, want ErrOverflow", err)
	}

	cap40 := capacityAtDepth(uint8(maxSupportedDepth))
	totalOverflow := baseRequest()
	totalOverflow.SizeBytes = cap40 * chunkPayloadBytes
	totalOverflow.Duration = time.Second
	totalOverflow.BlockTime = time.Second
	if _, err := Calculate(totalOverflow, chain.Economics{LastPrice: 1 << 30}, baseGas(), baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrOverflow) {
		t.Fatalf("total amount overflow error = %v, want ErrOverflow", err)
	}
}

// TestCalculateImpossibleCapacity checks a size that no supported depth covers.
func TestCalculateImpossibleCapacity(t *testing.T) {
	req := baseRequest()
	req.SizeBytes = math.MaxUint64
	if _, err := Calculate(req, baseEconomics(), baseGas(), baseObserved, baseObserved, baseTTL); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("error = %v, want ErrCapacityExceeded", err)
	}
}

// TestCalculateClonesBigInts checks that the caller's gas price is cloned and
// that every returned big.Int is a fresh value.
func TestCalculateClonesBigInts(t *testing.T) {
	price := big.NewInt(1_000_000_000)
	gas := GasEstimates{ApproveGas: 50000, CreateGas: 200000, GasPrice: price}
	q, err := Calculate(baseRequest(), baseEconomics(), gas, baseObserved, baseObserved, baseTTL)
	if err != nil {
		t.Fatalf("Calculate: %v", err)
	}
	price.SetInt64(1)
	if want := big.NewInt(252_500_000_000_000); q.NativeGasCost.Cmp(want) != 0 {
		t.Fatalf("NativeGasCost changed with caller price: %s, want %s", q.NativeGasCost, want)
	}
	if q.InitialBalancePerChunk == nil || q.TotalBZZ == nil || q.NativeGasCost == nil {
		t.Fatal("returned big.Ints must be non-nil")
	}
}
