package ingest

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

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

type decisionKind uint8

const (
	decisionCompleted decisionKind = iota + 1
	decisionBlocked
	decisionRetryAfterCommit
)

type Decision struct {
	kind      decisionKind
	code      string
	reference string
	retryErr  error
}

func Completed(code, reference string) Decision {
	return Decision{kind: decisionCompleted, code: code, reference: reference}
}

func Blocked(reason, reference string) Decision {
	return Decision{kind: decisionBlocked, code: reason, reference: reference}
}

func RetryAfterCommit(err error) Decision {
	return Decision{kind: decisionRetryAfterCommit, retryErr: err}
}

func LoadForAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args]) (Receipt, error) {
	if job == nil || job.JobRow == nil || job.AttemptedAt == nil {
		return Receipt{}, ErrAttempt
	}
	marker := [2]int64{int64(job.Attempt), job.AttemptedAt.UnixMicro()}
	if err := river.MetadataSet(ctx, "webhook_attempt", marker); err != nil {
		return Receipt{}, err
	}
	if pool == nil || job.State != rivertype.JobStateRunning || job.Kind != Kind {
		return Receipt{}, ErrAttempt
	}
	var r Receipt
	err := pool.QueryRow(ctx, `SELECT id,source_id,provider_event_id,event_type,occurred_at,projection_version,projection
        FROM app.webhook_events WHERE id=$1 AND river_job_id=$2 AND state='pending'`, job.Args.ReceiptID, job.ID).
		Scan(&r.ID, &r.SourceID, &r.EventID, &r.Type, &r.OccurredAt, &r.Version, &r.Projection)
	if errors.Is(err, pgx.ErrNoRows) {
		return Receipt{}, river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return Receipt{}, err
	}
	return r, nil
}

func CheckAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args]) error {
	if tx == nil || job == nil || job.JobRow == nil || job.AttemptedAt == nil {
		return ErrAttempt
	}
	var state string
	err := tx.QueryRow(ctx, `SELECT state FROM app.webhook_events
        WHERE id=$1 AND river_job_id=$2 FOR UPDATE`, job.Args.ReceiptID, job.ID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && state != "pending") {
		return river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return err
	}

	var current bool
	err = tx.QueryRow(ctx, `SELECT NOT EXISTS (
            SELECT FROM app.webhook_conflicts WHERE receipt_id=$1 AND resolved_at IS NULL
        ) FROM app.river_job WHERE id=$2 AND kind=$3 AND state='running'
              AND attempt=$4 AND attempted_at=$5 AND args->>'receipt_id'=$1::uuid::text
        FOR UPDATE`, job.Args.ReceiptID, job.ID, Kind, job.Attempt, job.AttemptedAt).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !current) {
		return river.JobCancel(ErrAttempt)
	}
	return err
}

func RunAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args], apply func(pgx.Tx) (Decision, error)) error {
	if apply == nil {
		return ErrAttempt
	}
	var retryErr error
	if err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		if err := CheckAttemptTx(ctx, tx, job); err != nil {
			return err
		}
		d, err := apply(tx)
		if err != nil {
			return err
		}
		if d.kind == decisionRetryAfterCommit {
			if d.retryErr == nil {
				return errInvalidDecision
			}
			retryErr = d.retryErr
			return nil
		}
		return completeAttemptTx(ctx, tx, job, d)
	}); err != nil {
		return err
	}
	return retryErr
}

func CompleteTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args], apply func() (Decision, error)) error {
	if apply == nil {
		return ErrAttempt
	}
	if err := CheckAttemptTx(ctx, tx, job); err != nil {
		return err
	}

	d, err := apply()
	if err != nil {
		return err
	}
	return completeAttemptTx(ctx, tx, job, d)
}

func completeAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args], d Decision) error {
	if d.code == "" {
		return errInvalidDecision
	}
	var outcome, blockedReason string
	switch d.kind {
	case decisionCompleted:
		outcome = d.code
	case decisionBlocked:
		blockedReason = d.code
	default:
		return errInvalidDecision
	}
	tag, err := tx.Exec(ctx, `UPDATE app.webhook_events SET
        state=CASE WHEN $2='' THEN 'blocked' ELSE 'completed' END,
        outcome=nullif($2,''),blocked_reason=nullif($3,''),reference=nullif($4,''),
        completed_at=CASE WHEN $2<>'' THEN clock_timestamp() END
        WHERE id=$1 AND state='pending' AND river_job_id=$5`, job.Args.ReceiptID, outcome, blockedReason, d.reference, job.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	completed, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
	if err != nil {
		return err
	}
	if completed == nil || completed.ID != job.ID || completed.State != rivertype.JobStateCompleted {
		return ErrAttempt
	}
	return nil
}
