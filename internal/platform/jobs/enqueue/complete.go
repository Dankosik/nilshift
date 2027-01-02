package enqueue

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

// ErrInactive indicates that ctx is outside an active River worker execution
// or that the completed job row no longer matches the running attempt's ID,
// attempt number, or attempted_at timestamp.
var ErrInactive = errors.New("job_attempt_inactive")

// CompleteTx marks job completed inside the caller's transaction tx via
// [river.JobCompleteTx] and verifies that the returned row is completed with
// the exact same ID, Attempt, and AttemptedAt. It returns [ErrInactive] if the
// attempt was rescued or superseded.
func CompleteTx[T river.JobArgs](ctx context.Context, tx pgx.Tx, job *river.Job[T]) error {
	if _, err := river.ClientFromContextSafely[pgx.Tx](ctx); err != nil {
		return ErrInactive
	}
	done, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if done.ID != job.ID || done.State != rivertype.JobStateCompleted || done.Attempt != job.Attempt ||
		done.AttemptedAt == nil || job.AttemptedAt == nil || !done.AttemptedAt.Equal(*job.AttemptedAt) {
		return ErrInactive
	}
	return nil
}
