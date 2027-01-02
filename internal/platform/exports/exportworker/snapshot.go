package exportworker

import (
	"context"
	"errors"
	"io"
	"time"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/postgres"
)

// ErrAccessRevoked signals that the export owner lost permission; workers
// record access_revoked as a terminal run failure instead of retrying.
var ErrAccessRevoked = errors.New(exportjob.FailureAccessRevoked)

// Snapshot writes export bytes for actor and filter into dst and returns the
// non-zero snapshot timestamp. Exceeding Profile.MaxResultBytes yields
// io.ErrShortWrite and records result_too_large as a terminal failure.
type Snapshot[T any] func(ctx context.Context, actor exportjob.Actor, filter T, dst io.Writer) (time.Time, error)

type outcome struct {
	data        []byte
	snapshotAt  *time.Time
	failureCode string
}

type boundedBuffer struct {
	data     []byte
	limit    int
	overflow bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.overflow || len(p) > b.limit-len(b.data) {
		b.overflow = true
		return 0, io.ErrShortWrite
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func (g generation[T]) capture(ctx context.Context, snapshot Snapshot[T], limit int) (outcome, error) {
	dst := boundedBuffer{limit: limit}
	at, err := snapshot(ctx, g.owner, g.filter, &dst)
	switch {
	case errors.Is(err, ErrAccessRevoked):
		return outcome{failureCode: exportjob.FailureAccessRevoked}, nil
	case dst.overflow:
		return outcome{failureCode: exportjob.FailureResultTooLarge}, nil
	case err != nil:
		return outcome{}, err
	case at.IsZero() || len(dst.data) == 0:
		return outcome{}, postgres.ErrTarget
	default:
		return outcome{data: dst.data, snapshotAt: &at}, nil
	}
}
