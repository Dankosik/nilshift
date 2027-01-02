// Package budget provides Layer 1 deadline and write-budget calculations.
//
// Helpers derive bounded child contexts that preserve a caller reply reserve
// before the parent deadline expires and validate write timeout budgets against
// commit and reply reserves.
package budget

import (
	"context"
	"time"
)

// CallerReserve is the default duration withheld before a parent context
// deadline so the caller retains time to persist state or send a reply after
// an inner operation times out.
const CallerReserve = 50 * time.Millisecond

// OperationContext derives a child context bounded by maximum and clamped to
// parent's deadline minus CallerReserve. Callers must call the returned
// CancelFunc.
func OperationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	return OperationContextWithReserve(parent, maximum, CallerReserve)
}

// OperationContextWithReserve derives a child context bounded by maximum and
// clamped to parent's deadline minus positive reserve when parent has a
// deadline. Non-positive reserve values leave the parent deadline unshifted.
// Callers must call the returned CancelFunc.
func OperationContextWithReserve(parent context.Context, maximum, reserve time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok {
		if reserve > 0 {
			limit = limit.Add(-reserve)
		}
		if limit.Before(deadline) {
			deadline = limit
		}
	}
	return context.WithDeadline(parent, deadline)
}
