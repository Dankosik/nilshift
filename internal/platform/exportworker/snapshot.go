package exportworker

import (
	"context"
	"errors"
	"io"
	"time"

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/postgres"
)

const accessRevokedCode = "access_revoked"

var ErrAccessRevoked = errors.New(accessRevokedCode)

type Snapshot[T any] func(ctx context.Context, actor exportjob.Actor, filter T, dst io.Writer) (time.Time, error)

type outcome struct {
	data    []byte
	at      *time.Time
	failure string
}

type snapshotBuffer struct {
	data     []byte
	overflow bool
}

func (b *snapshotBuffer) Write(p []byte) (int, error) {
	if b.overflow || len(p) > cap(b.data)-len(b.data) {
		b.overflow = true
		return 0, io.ErrShortWrite
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func (g generation[T]) capture(ctx context.Context, snapshot Snapshot[T], limit int) (outcome, error) {
	dst := snapshotBuffer{data: make([]byte, 0, limit)}
	at, err := snapshot(ctx, g.owner, g.filter, &dst)
	switch {
	case errors.Is(err, ErrAccessRevoked):
		return outcome{failure: accessRevokedCode}, nil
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
