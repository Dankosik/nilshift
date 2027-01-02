package telemetry

import (
	"math"
	"testing"
)

func TestRuntimeMemoryUsed(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		total     uint64
		released  uint64
		stacks    uint64
		wantStack int64
		wantOther int64
	}{
		{"normal", 1000, 300, 200, 200, 500},
		{"released_exceeds_total", 100, 250, 40, 40, 0},
		{"stacks_exceed_used", 500, 400, 200, 200, 0},
		{"clamps_to_max_int64", math.MaxUint64, 0, math.MaxUint64, math.MaxInt64, 0},
		{"clamps_other_to_max_int64", math.MaxUint64, 0, 10, 10, math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotStack, gotOther := runtimeMemoryUsed(tc.total, tc.released, tc.stacks)
			if gotStack != tc.wantStack || gotOther != tc.wantOther {
				t.Fatalf("runtimeMemoryUsed(%d, %d, %d) = (%d, %d), want (%d, %d)",
					tc.total, tc.released, tc.stacks, gotStack, gotOther, tc.wantStack, tc.wantOther)
			}
		})
	}
}
