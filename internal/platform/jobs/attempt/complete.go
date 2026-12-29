package attempt

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

var ErrInactive = errors.New("job_attempt_inactive")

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
