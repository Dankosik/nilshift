package budget_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"example.com/backend/internal/platform/service/budget"
)

func TestOperationContextRespectsCallerReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, stop := budget.OperationContext(parent, 200*time.Millisecond)
		defer stop()
		if got, ok := ctx.Deadline(); !ok || time.Until(got) != 200*time.Millisecond {
			t.Fatalf("unbounded OperationContext deadline = (%v, %v), want 200ms", got, ok)
		}
		cancel()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("canceled parent err = %v, want Canceled", ctx.Err())
		}

		parentLimit := time.Now().Add(300 * time.Millisecond)
		shortParent, stopShort := context.WithDeadline(t.Context(), parentLimit)
		defer stopShort()
		bounded, stopBounded := budget.OperationContext(shortParent, time.Second)
		defer stopBounded()
		if got, ok := bounded.Deadline(); !ok || !got.Equal(parentLimit.Add(-budget.CallerReserve)) || time.Until(got) != 250*time.Millisecond {
			t.Fatalf("bounded deadline = (%v, %v), want 250ms", got, ok)
		}

		looseParent, stopLoose := context.WithDeadline(t.Context(), time.Now().Add(5*time.Second))
		defer stopLoose()
		capped, stopCapped := budget.OperationContext(looseParent, 150*time.Millisecond)
		defer stopCapped()
		if got, ok := capped.Deadline(); !ok || time.Until(got) != 150*time.Millisecond {
			t.Fatalf("loose parent capped deadline = (%v, %v), want 150ms", got, ok)
		}

		tightParent, stopTight := context.WithDeadline(t.Context(), time.Now().Add(budget.CallerReserve/2))
		defer stopTight()
		expired, stopExpired := budget.OperationContext(tightParent, time.Second)
		defer stopExpired()
		if !errors.Is(expired.Err(), context.DeadlineExceeded) {
			t.Fatalf("sub-reserve parent err = %v, want DeadlineExceeded", expired.Err())
		}
	})
}

func TestOperationContextWithReserveBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		maximum time.Duration
		reserve time.Duration
		want    time.Duration
	}{
		{"positive_reserve", time.Second, 100 * time.Millisecond, 200 * time.Millisecond},
		{"zero_reserve", time.Second, 0, 300 * time.Millisecond},
		{"negative_reserve", time.Second, -100 * time.Millisecond, 300 * time.Millisecond},
		{"min_int64_reserve", time.Second, math.MinInt64, 300 * time.Millisecond},
		{"shorter_maximum", 150 * time.Millisecond, 100 * time.Millisecond, 150 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parentLimit := time.Now().Add(300 * time.Millisecond)
				parent, cancel := context.WithDeadline(t.Context(), parentLimit)
				defer cancel()
				ctx, stop := budget.OperationContextWithReserve(parent, tc.maximum, tc.reserve)
				defer stop()
				if got, ok := ctx.Deadline(); !ok || time.Until(got) != tc.want {
					t.Fatalf("deadline = (%v, %v), want %v remaining", got, ok, tc.want)
				}
				if err := ctx.Err(); err != nil {
					t.Fatalf("unexpected context error: %v", err)
				}
			})
		})
	}
}
