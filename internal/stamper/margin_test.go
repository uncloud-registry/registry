package stamper

import (
	"math"
	"testing"
)

// MarginForTail must reproduce the plan's balls-in-bins table: the smallest
// margin whose modelled risk is below the accepted cutoff.
func TestMarginForTailTable(t *testing.T) {
	cases := []struct {
		tail uint64
		want uint16
	}{
		{0, 1},
		{256, 4},
		{512, 4},
		{2048, 5},
		{8192, 7},
	}
	for _, tc := range cases {
		if got := MarginForTail(tc.tail); got != tc.want {
			t.Fatalf("MarginForTail(%d) = %d, want %d", tc.tail, got, tc.want)
		}
	}
	// 8192 needs more than the plan's margin 5.
	if m := MarginForTail(8192); m <= 5 {
		t.Fatalf("MarginForTail(8192) = %d, want > 5", m)
	}
}

// The underlying Poisson risk must match the plan's table values.
func TestMarginTailRiskTable(t *testing.T) {
	cases := []struct {
		tail   uint64
		margin uint16
		want   float64
	}{
		{256, 2, 6.5e-4},
		{256, 3, 6.3e-7},
		{512, 2, 5.2e-3},
		{512, 3, 1.0e-5},
		{2048, 4, 1.6e-5},
		{2048, 5, 8e-8},
		{8192, 3, 0.45},
		{8192, 5, 3.1e-4},
	}
	for _, tc := range cases {
		got := tailRisk(tc.tail, tc.margin)
		if tc.want == 0 {
			if got != 0 {
				t.Fatalf("tailRisk(%d,%d) = %g, want 0", tc.tail, tc.margin, got)
			}
			continue
		}
		rel := math.Abs(got-tc.want) / tc.want
		if rel > 0.2 {
			t.Fatalf("tailRisk(%d,%d) = %g, want ~%g (rel err %g)", tc.tail, tc.margin, got, tc.want, rel)
		}
	}
}

// The margin is non-decreasing in the tail length.
func TestMarginForTailMonotonic(t *testing.T) {
	prev := MarginForTail(0)
	for tail := uint64(1); tail <= 30000; tail += 13 {
		got := MarginForTail(tail)
		if got < prev {
			t.Fatalf("MarginForTail(%d) = %d dropped below previous %d", tail, got, prev)
		}
		prev = got
	}
}

func TestMarginRiskPolicy(t *testing.T) {
	// The default policy is the plan's ~1e-7 target: 512 -> 4, 2048 -> 5.
	if got := MarginForTail(512); got != 4 {
		t.Fatalf("MarginForTail(512) = %d, want 4 at the default 1e-7", got)
	}
	// The older 1e-5 reading gives 3 at 512, and TailRisk agrees.
	if got := MarginForRisk(512, 1.5e-5); got != 3 {
		t.Fatalf("MarginForRisk(512, 1.5e-5) = %d, want 3", got)
	}
	if r := TailRisk(512, MarginForTail(512)); r >= DefaultMarginRisk {
		t.Fatalf("risk %g at the chosen margin is not below the target", r)
	}
	// A tail too long for any margin returns MaxMargin: the caller must check.
	if got := MarginForRisk(1<<40, 1e-12); got != MaxMargin {
		t.Fatalf("got %d, want MaxMargin", got)
	}
}
