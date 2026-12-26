package budget

import (
	"context"
	"time"
)

const CallerReserve = 50 * time.Millisecond

func OperationContext(parent context.Context, maximum time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(maximum)
	if limit, ok := parent.Deadline(); ok && limit.Add(-CallerReserve).Before(deadline) {
		deadline = limit.Add(-CallerReserve)
	}
	return context.WithDeadline(parent, deadline)
}
