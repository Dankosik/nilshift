package enqueue

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
)

const (
	// AttemptGuardKey is the River job metadata key consumed by the
	// app.job_attempt_guard trigger on app.river_job.
	AttemptGuardKey = "nilshift_attempt"

	// AttemptGuardTrigger is the PostgreSQL trigger name installed on
	// app.river_job for generic stale-attempt fencing.
	AttemptGuardTrigger = "job_attempt_guard"

	// AttemptGuardSQL is a SQL boolean predicate verifying that
	// [AttemptGuardTrigger] is enabled on app.river_job.
	AttemptGuardSQL = `EXISTS (SELECT FROM pg_catalog.pg_trigger WHERE tgrelid='app.river_job'::regclass AND tgname='` + AttemptGuardTrigger + `' AND tgenabled IN ('O','A'))`
)

// ErrInactive indicates that ctx is outside an active River worker execution
// or that the completed job row no longer matches the running attempt's ID,
// attempt number, or attempted_at timestamp.
var ErrInactive = errors.New("job_attempt_inactive")

// GuardAttempt records job's active attempt marker under [AttemptGuardKey] in
// River job metadata so app.job_attempt_guard fences stale updates. It returns
// [ErrInactive] if job or job.AttemptedAt is nil.
func GuardAttempt(ctx context.Context, job *rivertype.JobRow) error {
	return GuardAttemptForKey(ctx, job, AttemptGuardKey)
}

// GuardAttemptForKey records job's active attempt marker under key in River
// job metadata for an attempt-guard trigger on app.river_job. It returns
// [ErrInactive] if job, job.AttemptedAt, or key is empty.
func GuardAttemptForKey(ctx context.Context, job *rivertype.JobRow, key string) error {
	if job == nil || job.AttemptedAt == nil || key == "" {
		return ErrInactive
	}
	marker := [2]int64{int64(job.Attempt), job.AttemptedAt.UnixMicro()}
	return river.MetadataSet(ctx, key, marker)
}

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
	if !matchesCompletedAttempt(job.JobRow, done.JobRow) {
		return ErrInactive
	}
	return nil
}

func matchesCompletedAttempt(want, got *rivertype.JobRow) bool {
	return got.ID == want.ID &&
		got.State == rivertype.JobStateCompleted &&
		got.Attempt == want.Attempt &&
		got.AttemptedAt != nil &&
		want.AttemptedAt != nil &&
		got.AttemptedAt.Equal(*want.AttemptedAt)
}
