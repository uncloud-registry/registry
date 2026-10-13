package stamper

import "math"

// marginBuckets is the number of collision buckets (bucket depth 16). Lost-tail
// reservations land in these buckets like balls in bins; a restore is unsafe if
// any bucket received more lost-tail chunks than the margin.
const marginBuckets = 65536

// marginRiskThreshold is the modelled risk below which a margin is accepted.
// The plan's table treats 1.0e-5 (tail 512, margin 3) as safe and 1.6e-5 (tail
// 2048, margin 4) as not, so the working cutoff sits between those two values:
// 1.5e-5 yields 512 -> 3, 2048 -> 5 and 8192 -> >5. The plan's prose target of
// "~1e-7" is stricter still and would demand a larger margin at 512.
const marginRiskThreshold = 1.5e-5

// MarginForTail returns the smallest restore margin M in [1,16] whose modelled
// risk is below marginRiskThreshold for an unsnapshotted tail of the given
// length. The model is the plan's balls-in-bins Poisson approximation: with
// lambda = tail/marginBuckets, a single bucket violates when it receives more
// than M chunks (X > M), and the risk is 1-(1-P(X > M))^marginBuckets. A tail of
// 512 needs 3, 2048 needs 5 and 8192 needs more than 5. The result is monotonic
// non-decreasing in the tail.
func MarginForTail(tail uint64) uint16 {
	for m := uint16(1); m <= 16; m++ {
		if tailRisk(tail, m) < marginRiskThreshold {
			return m
		}
	}
	return 16
}

// tailRisk is the modelled probability that at least one of the marginBuckets
// buckets receives more than margin lost-tail chunks, for X ~ Poisson(tail/65536).
func tailRisk(tail uint64, margin uint16) float64 {
	if tail == 0 {
		return 0
	}
	lambda := float64(tail) / float64(marginBuckets)
	// A bucket violates when it got more than margin chunks: X >= margin+1.
	p := poissonUpperTail(lambda, int(margin)+1)
	if p <= 0 {
		return 0
	}
	risk := 1 - math.Pow(1-p, marginBuckets)
	if risk < 0 {
		return 0
	}
	return risk
}

// poissonUpperTail returns P(X >= k) for X ~ Poisson(lambda). It accumulates the
// lower tail and complements; for the small k and lambda this package uses that
// is accurate enough near the margin threshold, and it never loops without bound.
func poissonUpperTail(lambda float64, k int) float64 {
	if k <= 0 {
		return 1
	}
	if lambda <= 0 {
		return 0
	}
	pmf := math.Exp(-lambda)
	cdf := pmf
	for i := 1; i < k; i++ {
		pmf *= lambda / float64(i)
		cdf += pmf
	}
	if cdf >= 1 {
		return 0
	}
	return 1 - cdf
}
