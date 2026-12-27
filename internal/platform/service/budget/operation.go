package budget

import (
	"context"
	"time"
)

const CallerReserve = 50 * time.Millisecond

func OperationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	return OperationContextWithReserve(parent, maximum, CallerReserve)
}

func OperationContextWithReserve(parent context.Context, maximum, reserve time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-reserve).Before(deadline) {
		deadline = limit.Add(-reserve)
	}
	return context.WithDeadline(parent, deadline)
}
