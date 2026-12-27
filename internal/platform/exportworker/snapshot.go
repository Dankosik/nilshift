package exportworker

import (
	"context"
	"errors"
	"io"
	"time"

	"example.com/backend/internal/platform/postgres"
)

var ErrAccessRevoked = errors.New("access_revoked")

type Snapshot[T any] func(ctx context.Context, tenant, user string, filter T, dst io.Writer) (time.Time, error)

type outcome struct {
	data    []byte
	at      *time.Time
	failure string
}

type bounded struct {
	data     []byte
	overflow bool
}

func (b *bounded) Write(p []byte) (int, error) {
	if b.overflow || len(p) > cap(b.data)-len(b.data) {
		b.overflow = true
		return 0, io.ErrShortWrite
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func capture[T any](ctx context.Context, limit int, snapshot Snapshot[T], tenant, user string, filter T) (outcome, error) {
	dst := bounded{data: make([]byte, 0, limit)}
	at, err := snapshot(ctx, tenant, user, filter, &dst)
	switch {
	case errors.Is(err, ErrAccessRevoked):
		return outcome{failure: "access_revoked"}, nil
	case dst.overflow:
		return outcome{failure: "result_too_large"}, nil
	case err != nil:
		return outcome{}, err
	case at.IsZero() || len(dst.data) == 0:
		return outcome{}, postgres.ErrTarget
	default:
		return outcome{data: dst.data, at: &at}, nil
	}
}
