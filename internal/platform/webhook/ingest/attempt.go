package ingest

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/attempt"
	"example.com/backend/internal/platform/postgres"
)

const (
	Kind  = "webhook_v1"
	Queue = "webhook"
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

var (
	ErrAttempt         error = reasonError("webhook_attempt_inactive")
	errInvalidDecision       = errors.New("webhook_decision_invalid")
)

type Args struct {
	ReceiptID string `json:"receipt_id"`
}

func (Args) Kind() string                 { return Kind }
func (Args) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: Queue} }

type Receipt struct {
	ID, SourceID, EventID, Type string
	OccurredAt                  time.Time
	Version                     int
	Projection                  []byte
}

type Decision struct {
	outcome       string
	blockedReason string
	reference     string
	retryErr      error
}

func Completed(code, reference string) Decision {
	return Decision{outcome: code, reference: reference}
}

func Blocked(reason, reference string) Decision {
	return Decision{blockedReason: reason, reference: reference}
}

func RetryAfterCommit(err error) Decision {
	return Decision{retryErr: err}
}

const (
	jobMatch       = `kind=@kind AND queue=@queue AND args=jsonb_build_object('receipt_id',@receipt::uuid)`
	runningAttempt = `id=@job AND ` + jobMatch + `
        AND state='running' AND attempt=@attempt AND attempted_at=@started`
)

func attemptArgs(job *river.Job[Args]) pgx.StrictNamedArgs {
	return pgx.StrictNamedArgs{
		"job": job.ID, "kind": Kind, "queue": Queue, "receipt": job.Args.ReceiptID,
		"attempt": job.Attempt, "started": job.AttemptedAt,
	}
}

type Attempt struct {
	Receipt Receipt
	run     func(func(pgx.Tx) (Decision, error)) error
}

func LoadForAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args]) (Attempt, error) {
	if job == nil || job.JobRow == nil || job.AttemptedAt == nil {
		return Attempt{}, ErrAttempt
	}
	marker := [2]int64{int64(job.Attempt), job.AttemptedAt.UnixMicro()}
	if err := river.MetadataSet(ctx, "webhook_attempt", marker); err != nil {
		return Attempt{}, err
	}
	if pool == nil || job.State != rivertype.JobStateRunning || job.Kind != Kind {
		return Attempt{}, ErrAttempt
	}
	var r Receipt
	err := pool.QueryRow(ctx, `SELECT id,source_id,provider_event_id,event_type,occurred_at,projection_version,projection
        FROM app.webhook_events
        WHERE id=@receipt AND river_job_id=@job AND state='pending'
            AND EXISTS (SELECT FROM app.river_job WHERE `+runningAttempt+`)`, attemptArgs(job)).
		Scan(&r.ID, &r.SourceID, &r.EventID, &r.Type, &r.OccurredAt, &r.Version, &r.Projection)
	if errors.Is(err, pgx.ErrNoRows) {
		return Attempt{}, river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return Attempt{}, err
	}
	var started atomic.Bool
	return Attempt{
		Receipt: r,
		run: func(apply func(pgx.Tx) (Decision, error)) error {
			if started.Swap(true) {
				return ErrAttempt
			}
			return runAttempt(ctx, pool, job, apply)
		},
	}, nil
}

func (a Attempt) Run(apply func(pgx.Tx) (Decision, error)) error {
	if a.run == nil || apply == nil {
		return ErrAttempt
	}
	return a.run(apply)
}

func checkAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args]) error {
	var state string
	err := tx.QueryRow(ctx, `SELECT state FROM app.webhook_events
        WHERE id=$1 AND river_job_id=$2 FOR UPDATE`, job.Args.ReceiptID, job.ID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && state != "pending") {
		return river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return err
	}

	var conflictFree bool
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS (
            SELECT FROM app.webhook_conflicts WHERE receipt_id=@receipt AND resolved_at IS NULL
        ) FROM app.river_job WHERE `+runningAttempt+` FOR UPDATE`, attemptArgs(job)).Scan(&conflictFree)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !conflictFree) {
		return river.JobCancel(ErrAttempt)
	}
	return err
}

func runAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args], apply func(pgx.Tx) (Decision, error)) error {
	var retryErr error
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		if err := checkAttemptTx(ctx, tx, job); err != nil {
			return err
		}
		d, err := apply(tx)
		if err != nil {
			return err
		}
		if d.retryErr == nil {
			return finalizeAttemptTx(ctx, tx, job, d)
		}
		retryErr = d.retryErr
		return nil
	})
	if err != nil {
		return err
	}
	return retryErr
}

func finalizeAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args], d Decision) error {
	var state string
	switch {
	case d.outcome != "":
		state = "completed"
	case d.blockedReason != "":
		state = "blocked"
	default:
		return errInvalidDecision
	}
	tag, err := tx.Exec(ctx, `UPDATE app.webhook_events SET
        state=$3, outcome=nullif($4,''), blocked_reason=nullif($5,''), reference=nullif($6,''),
        completed_at=CASE WHEN $3='completed' THEN clock_timestamp() END
        WHERE id=$1 AND river_job_id=$2 AND state='pending'`,
		job.Args.ReceiptID, job.ID, state, d.outcome, d.blockedReason, d.reference)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	err = attempt.CompleteTx(ctx, tx, job)
	if errors.Is(err, attempt.ErrInactive) {
		return ErrAttempt
	}
	return err
}
