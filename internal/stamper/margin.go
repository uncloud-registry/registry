package stamper

import "math"

// marginBuckets is the number of collision buckets (bucket depth 16). Lost-tail
// reservations land in these buckets like balls in bins; a restore is unsafe if
// any bucket received more lost-tail chunks than the margin.
const marginBuckets = 65536

// DefaultMarginRisk is the per-restore probability of re-issuing a slot that
// MarginForTail accepts. It is the plan's stated target (about 1e-7); at that
// target a tail of 512 needs margin 4 and a tail of 2048 needs margin 5. The
// plan's older table entry "margin 3 is safe at 512" is a 1e-5 risk. Callers
// that want a different policy use MarginForRisk.
const DefaultMarginRisk = 1e-7

// MaxMargin is the largest margin MarginForRisk returns. Reaching it means the
// tail is too long for any sensible margin: shorten the tail (lower MaxTail).
const MaxMargin uint16 = 16

// MarginForTail is MarginForRisk at DefaultMarginRisk.
func MarginForTail(tail uint64) uint16 { return MarginForRisk(tail, DefaultMarginRisk) }

// MarginForRisk returns the smallest restore margin M in [1,MaxMargin] whose
// modelled risk is below maxRisk for an unsnapshotted tail of the given
// length, or MaxMargin when none is (the caller must then shorten the tail;
// compare with TailRisk). The model is the plan's balls-in-bins Poisson approximation: with
// lambda = tail/marginBuckets, a single bucket violates when it receives more
// than M chunks (X > M), and the risk is 1-(1-P(X > M))^marginBuckets. A tail of
// A bucket that lost k tail chunks reuses a slot exactly when k > M. The result
// is monotonic non-decreasing in the tail.
func MarginForRisk(tail uint64, maxRisk float64) uint16 {
	for m := uint16(1); m <= MaxMargin; m++ {
		if tailRisk(tail, m) < maxRisk {
			return m
		}
	}
	return MaxMargin
}

// TailRisk is the modelled probability that a restore with the given margin
// re-issues at least one slot after losing an unsnapshotted tail of that length.
func TailRisk(tail uint64, margin uint16) float64 { return tailRisk(tail, margin) }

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
