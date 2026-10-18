package quote

import (
	"encoding/binary"
	"math/bits"
	"math/rand"
	"sort"

	"github.com/uncloud-registry/registry/internal/controlplane/chain"
)

// Capacity model constants.
//
// The capacity model is derived from a deterministic simulation of Bee's
// postage bucket/index reservation rules. See
// docs/evidence/phase4-capacity-simulation.md for the exact command, seed,
// PRNG, trial count, distribution, and derivation.
const (
	// chunkPayloadBytes is Bee's fixed chunk payload size in bytes.
	chunkPayloadBytes uint64 = 4096

	// minSupportedDepth and maxSupportedDepth bound the postage depths a v1
	// quote may select.
	minSupportedDepth = 17
	maxSupportedDepth = 40

	// simulationDepth is the postage depth used to sample bucket utilization.
	// Its difference from chain.BucketDepth (16) is the per-bucket slot count.
	simulationDepth uint8 = 20

	// simulationTrials is the number of independent fixed-seed trials, at the
	// 512-trial floor the task requires.
	simulationTrials = 512

	// simulationSeed is the fixed seed of the deterministic PRNG.
	simulationSeed int64 = 0x5EEDC0DE

	// utilizationDenominator expresses the pinned fraction in basis points.
	utilizationDenominator uint64 = 10000

	// mediumDataChunks / mediumParityChunks are Bee's full-intermediate-chunk
	// erasure ratio: 95 data chunks require 9 parity chunks.
	mediumDataChunks   uint64 = 95
	mediumParityChunks uint64 = 9
	mediumTotalChunks  uint64 = mediumDataChunks + mediumParityChunks
)

// pinnedUtilizationBPS is the conservative depth-20 utilization in basis
// points: the p1 (first-percentile) usable-slot fraction of the fixed-seed
// simulation, rounded down to whole basis points. It is a derived constant, not
// a copied one: TestPinnedFractionMatchesSimulation recomputes the complete
// fixed-seed sample and must derive this exact value.
//
// Evidence: docs/evidence/phase4-capacity-simulation.md
const pinnedUtilizationBPS uint32 = 2181

// CapacityDistribution is the complete summary of a fixed-seed simulation.
type CapacityDistribution struct {
	Depth  uint8
	Trials int
	Min    int
	P1     int
	P5     int
	P50    int
	P95    int
	Max    int
	Mean   int
}

// simulateUsableSlots runs one trial: it generates identity addresses from the
// fixed-seed PRNG and reserves them by Bee's bucket/index rules until the first
// bucket would require slot slotsPerBucket+1. The successful reservations are
// returned. A bucket is the big-endian top chain.BucketDepth address bits
// (binary.BigEndian.Uint32(addr[:4]) >> (32-chain.BucketDepth)), matching Bee
// v2.8.2 pkg/postage/stampissuer.go:384-385 toBucket.
func simulateUsableSlots(depth uint8, seed int64) int {
	slotsPerBucket := 1 << (depth - chain.BucketDepth)
	numBuckets := 1 << chain.BucketDepth
	counts := make([]uint16, numBuckets)
	rng := rand.New(rand.NewSource(seed))

	var addr [32]byte
	usable := 0
	for {
		// math/rand's Read never returns an error; the source is deterministic.
		_, _ = rng.Read(addr[:])
		bucket := binary.BigEndian.Uint32(addr[:4]) >> (32 - chain.BucketDepth)
		if int(counts[bucket]) >= slotsPerBucket {
			return usable
		}
		counts[bucket]++
		usable++
	}
}

// capacitySimulationSample runs trials independent fixed-seed trials at depth
// and returns each trial's usable-slot count sorted ascending.
func capacitySimulationSample(seed int64, trials int, depth uint8) []int {
	samples := make([]int, trials)
	for i := 0; i < trials; i++ {
		samples[i] = simulateUsableSlots(depth, seed+int64(i))
	}
	sort.Ints(samples)
	return samples
}

// distributionOf summarises a sorted sample using the nearest-rank percentile
// definition (rank = ceil(p/100 * n)).
func distributionOf(sample []int, depth uint8) CapacityDistribution {
	n := len(sample)
	if n == 0 {
		return CapacityDistribution{Depth: depth}
	}
	total := 0
	for _, v := range sample {
		total += v
	}
	return CapacityDistribution{
		Depth:  depth,
		Trials: n,
		Min:    sample[0],
		P1:     percentile(sample, 1),
		P5:     percentile(sample, 5),
		P50:    percentile(sample, 50),
		P95:    percentile(sample, 95),
		Max:    sample[n-1],
		Mean:   total / n,
	}
}

// percentile is the nearest-rank percentile of a sorted slice.
func percentile(sorted []int, p int) int {
	n := len(sorted)
	rank := (p*n + 99) / 100
	if rank < 1 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	return sorted[rank-1]
}

// derivedUtilizationBPS converts a distribution's p1 usable-slot count into a
// whole basis-point fraction of the depth's theoretical slot count, rounded
// down.
func derivedUtilizationBPS(dist CapacityDistribution) uint32 {
	theoretical := uint64(1) << dist.Depth
	return uint32(uint64(dist.P1) * utilizationDenominator / theoretical)
}

// capacityAtDepth returns the conservative stamped-chunk capacity at depth:
// floor(2^depth * pinnedUtilizationBPS / utilizationDenominator), using checked
// integer arithmetic.
func capacityAtDepth(depth uint8) uint64 {
	hi, lo := bits.Mul64(uint64(1)<<depth, uint64(pinnedUtilizationBPS))
	if hi != 0 {
		return 0
	}
	return lo / utilizationDenominator
}
