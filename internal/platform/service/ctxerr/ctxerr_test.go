package ctxerr_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/ctxerr"
)

func TestInterruption(t *testing.T) {
	stop := errors.New("stop")
	canceled, cancel := context.WithCancelCause(t.Context())
	cancel(stop)
	expired, done := context.WithDeadlineCause(t.Context(), time.Time{}, stop)
	defer done()
	mixed := fmt.Errorf("operation: %w", errors.Join(stop, errors.New("lost reply")))
	for _, tc := range []struct {
		ctx            context.Context
		err            error
		only, canceled bool
	}{
		{t.Context(), context.Canceled, false, false},
		{canceled, nil, false, false},
		{canceled, fmt.Errorf("read: %w", stop), true, true},
		{canceled, errors.Join(context.Canceled, stop), true, true},
		{canceled, mixed, false, false},
		{expired, mixed, false, false},
		{expired, context.Canceled, false, false},
		{expired, context.DeadlineExceeded, true, false},
		{expired, stop, true, false},
	} {
		if ctxerr.Only(tc.ctx, tc.err) != tc.only || ctxerr.Canceled(tc.ctx, tc.err) != tc.canceled {
			t.Errorf("context %v, error %v: want only=%t canceled=%t", tc.ctx.Err(), tc.err, tc.only, tc.canceled)
		}
	}
}
