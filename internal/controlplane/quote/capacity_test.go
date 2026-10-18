package quote

import (
	"math/bits"
	"reflect"
	"sort"
	"sync"
	"testing"
)

var (
	fixedSampleOnce sync.Once
	fixedSample     []int
)

// fixedSeedSample computes the complete fixed-seed sample once and shares it
// across assertions that only need to read it.
func fixedSeedSample() []int {
	fixedSampleOnce.Do(func() {
		fixedSample = capacitySimulationSample(simulationSeed, simulationTrials, simulationDepth)
	})
	return fixedSample
}

// TestSimulateUsableSlotsDeterministic proves the depth-20 simulation is a pure
// function of (depth, seed): two runs agree, and the count lands strictly
// inside the theoretical slot count.
func TestSimulateUsableSlotsDeterministic(t *testing.T) {
	first := simulateUsableSlots(simulationDepth, simulationSeed)
	second := simulateUsableSlots(simulationDepth, simulationSeed)
	if first != second {
		t.Fatalf("simulation not deterministic: %d != %d", first, second)
	}
	theoretical := 1 << simulationDepth
	if first <= 0 || first >= theoretical {
		t.Fatalf("usable slots %d outside (0,%d)", first, theoretical)
	}
}

// TestCapacitySimulationSampleDeterministic proves the full fixed-seed sample is
// reproducible, has the required trial count, and is returned sorted ascending.
func TestCapacitySimulationSampleDeterministic(t *testing.T) {
	first := capacitySimulationSample(simulationSeed, simulationTrials, simulationDepth)
	second := capacitySimulationSample(simulationSeed, simulationTrials, simulationDepth)
	if len(first) != simulationTrials {
		t.Fatalf("sample length = %d, want %d", len(first), simulationTrials)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("fixed-seed sample is not reproducible")
	}
	if !sort.IntsAreSorted(first) {
		t.Fatal("sample must be sorted ascending")
	}
	if simulationTrials < 512 {
		t.Fatalf("trial count %d is below the 512 floor", simulationTrials)
	}
}

// TestCapacityDistributionSummary checks the complete summary is emitted and is
// internally consistent (ordered percentiles, mean inside [min,max]).
func TestCapacityDistributionSummary(t *testing.T) {
	sample := fixedSeedSample()
	dist := distributionOf(sample, simulationDepth)
	if dist.Trials != simulationTrials {
		t.Fatalf("distribution trials = %d, want %d", dist.Trials, simulationTrials)
	}
	if !(dist.Min <= dist.P1 && dist.P1 <= dist.P5 && dist.P5 <= dist.P50 &&
		dist.P50 <= dist.P95 && dist.P95 <= dist.Max) {
		t.Fatalf("percentiles not ordered: %+v", dist)
	}
	if dist.Mean < dist.Min || dist.Mean > dist.Max {
		t.Fatalf("mean %d outside [%d,%d]", dist.Mean, dist.Min, dist.Max)
	}
	bps := derivedUtilizationBPS(dist)
	t.Logf("depth=%d trials=%d min=%d p1=%d p5=%d p50=%d p95=%d max=%d mean=%d derivedBPS=%d",
		dist.Depth, dist.Trials, dist.Min, dist.P1, dist.P5, dist.P50, dist.P95, dist.Max, dist.Mean, bps)
	if bps == 0 || bps >= 10000 {
		t.Fatalf("derived utilization %d bps outside (0,10000)", bps)
	}
}

// TestPinnedFractionMatchesSimulation is the anti-copy check: it recomputes the
// whole fixed-seed sample and derives the p1 fraction rather than trusting the
// pinned constant.
func TestPinnedFractionMatchesSimulation(t *testing.T) {
	sample := fixedSeedSample()
	dist := distributionOf(sample, simulationDepth)
	derived := derivedUtilizationBPS(dist)
	if derived != pinnedUtilizationBPS {
		t.Fatalf("pinned fraction %d bps does not reproduce from fixed-seed simulation; derived %d bps",
			pinnedUtilizationBPS, derived)
	}
}

// TestCapacityAtDepthFormula checks capacity(d) == floor(2^d*bps/10000) for every
// supported depth and that capacity strictly increases with depth.
func TestCapacityAtDepthFormula(t *testing.T) {
	previous := uint64(0)
	for depth := uint8(minSupportedDepth); depth <= uint8(maxSupportedDepth); depth++ {
		hi, lo := bits.Mul64(uint64(1)<<depth, uint64(pinnedUtilizationBPS))
		if hi != 0 {
			t.Fatalf("depth %d product overflowed", depth)
		}
		want := lo / uint64(utilizationDenominator)
		got := capacityAtDepth(depth)
		if got != want {
			t.Fatalf("capacityAtDepth(%d) = %d, want %d", depth, got, want)
		}
		if got <= previous {
			t.Fatalf("capacityAtDepth(%d) = %d not greater than previous depth %d", depth, got, previous)
		}
		previous = got
	}
}
