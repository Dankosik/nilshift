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

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

const (
	// Kind is the River job kind for webhook intake processing jobs.
	Kind = "webhook_v1"
	// Queue is the River queue dedicated to webhook processing jobs.
	Queue = "webhook"

	attemptGuardKey = "webhook_attempt"
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

var (
	// ErrAttempt indicates the River attempt is inactive, superseded, or blocked by an open conflict.
	ErrAttempt         error = reasonError("webhook_attempt_inactive")
	errInvalidDecision       = errors.New("webhook_decision_invalid")
)

// Args is the River job payload referencing an app.webhook_events receipt ID.
type Args struct {
	ReceiptID string `json:"receipt_id"`
}

// Kind returns Kind.
func (Args) Kind() string { return Kind }

// InsertOpts routes webhook processing jobs to Queue.
func (Args) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: Queue} }

// Receipt holds the persisted webhook envelope and serialized JSON projection
// loaded for an active worker attempt.
type Receipt struct {
	ID         string
	SourceID   string
	EventID    string
	Type       string
	OccurredAt time.Time
	Version    int
	Projection []byte
}

type receiptState string

const (
	statePending   receiptState = "pending"
	stateCompleted receiptState = "completed"
	stateBlocked   receiptState = "blocked"
)

type decisionKind uint8

const (
	decisionInvalid decisionKind = iota
	decisionCompleted
	decisionBlocked
	decisionRetryAfterCommit
)

// Decision instructs Attempt.Run how to finalize app.webhook_events and the
// River job: Completed, Blocked, or RetryAfterCommit.
type Decision struct {
	kind          decisionKind
	outcome       string
	blockedReason string
	reference     string
	retryErr      error
}

// Completed finalizes the receipt as completed with outcome code and optional
// domain reference, and completes the River job in the same transaction.
func Completed(code, reference string) Decision {
	if code == "" {
		return Decision{}
	}
	return Decision{kind: decisionCompleted, outcome: code, reference: reference}
}

// Blocked finalizes the receipt as blocked with reason and optional domain
// reference for operator review, and completes the River job in the same
// transaction.
func Blocked(reason, reference string) Decision {
	if reason == "" {
		return Decision{}
	}
	return Decision{kind: decisionBlocked, blockedReason: reason, reference: reference}
}

// RetryAfterCommit commits work performed in tx while leaving the receipt
// pending and returning err to River for retry.
func RetryAfterCommit(err error) Decision {
	if err == nil {
		return Decision{}
	}
	return Decision{kind: decisionRetryAfterCommit, retryErr: err}
}

const (
	jobIdentitySQL = `kind = @kind AND queue = @queue
		AND args = jsonb_build_object('receipt_id', @receipt::uuid)`

	runningAttemptSQL = `id = @job AND ` + jobIdentitySQL + `
		AND state = 'running' AND attempt = @attempt AND attempted_at = @started`

	selectRunningReceiptSQL = `SELECT id, source_id, provider_event_id, event_type, occurred_at, projection_version, projection
		FROM app.webhook_events
		WHERE id = @receipt AND river_job_id = @job AND state = 'pending'
			AND EXISTS (SELECT FROM app.river_job WHERE ` + runningAttemptSQL + `)`

	lockReceiptForAttemptSQL = `SELECT state
		FROM app.webhook_events
		WHERE id = $1 AND river_job_id = $2
		FOR UPDATE`

	checkActiveAttemptConflictFreeSQL = `SELECT NOT EXISTS (
			SELECT FROM app.webhook_conflicts
			WHERE receipt_id = @receipt AND resolved_at IS NULL
		)
		FROM app.river_job
		WHERE ` + runningAttemptSQL + `
		FOR UPDATE`

	finalizeReceiptSQL = `UPDATE app.webhook_events
		SET state = $3,
			outcome = nullif($4, ''),
			blocked_reason = nullif($5, ''),
			reference = nullif($6, ''),
			completed_at = CASE WHEN $3 = 'completed' THEN clock_timestamp() END
		WHERE id = $1 AND river_job_id = $2 AND state = 'pending'`
)

func attemptArgs(job *river.Job[Args]) pgx.StrictNamedArgs {
	return pgx.StrictNamedArgs{
		"job":     job.ID,
		"kind":    Kind,
		"queue":   Queue,
		"receipt": job.Args.ReceiptID,
		"attempt": job.Attempt,
		"started": job.AttemptedAt,
	}
}

// Attempt binds a loaded Receipt to a single guarded transaction runner for one
// active River attempt. Run may be called at most once.
type Attempt struct {
	Receipt Receipt
	run     func(func(pgx.Tx) (Decision, error)) error
}

// LoadForAttempt records the River attempt marker in job metadata and loads the
// pending app.webhook_events row bound to this running River attempt. Missing
// or non-pending rows cancel the job with ErrAttempt.
func LoadForAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args]) (Attempt, error) {
	if job == nil || job.JobRow == nil {
		return Attempt{}, ErrAttempt
	}
	if err := enqueue.GuardAttemptForKey(ctx, job.JobRow, attemptGuardKey); err != nil {
		if errors.Is(err, enqueue.ErrInactive) {
			return Attempt{}, ErrAttempt
		}
		return Attempt{}, err
	}
	if pool == nil || job.State != rivertype.JobStateRunning || job.Kind != Kind {
		return Attempt{}, ErrAttempt
	}

	var receipt Receipt
	err := pool.QueryRow(ctx, selectRunningReceiptSQL, attemptArgs(job)).Scan(
		&receipt.ID,
		&receipt.SourceID,
		&receipt.EventID,
		&receipt.Type,
		&receipt.OccurredAt,
		&receipt.Version,
		&receipt.Projection,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Attempt{}, river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return Attempt{}, err
	}

	var executed atomic.Bool
	return Attempt{
		Receipt: receipt,
		run: func(apply func(pgx.Tx) (Decision, error)) error {
			if executed.Swap(true) {
				return ErrAttempt
			}
			return runAttempt(ctx, pool, job, apply)
		},
	}, nil
}

// Run executes apply at most once inside a transaction that locks the receipt
// and River job FOR UPDATE, cancels the job if unresolved conflicts exist or
// the attempt is inactive, and commits the returned Decision atomically.
func (a Attempt) Run(apply func(pgx.Tx) (Decision, error)) error {
	if a.run == nil || apply == nil {
		return ErrAttempt
	}
	return a.run(apply)
}

func runAttempt(ctx context.Context, pool *pgxpool.Pool, job *river.Job[Args], apply func(pgx.Tx) (Decision, error)) error {
	var retryErr error
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		if err := lockActiveAttemptTx(ctx, tx, job); err != nil {
			return err
		}
		decision, err := apply(tx)
		if err != nil {
			return err
		}
		if decision.kind == decisionRetryAfterCommit {
			retryErr = decision.retryErr
			return nil
		}
		return finalizeAttemptTx(ctx, tx, job, decision)
	})
	if err != nil {
		return err
	}
	return retryErr
}

func lockActiveAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args]) error {
	var state string
	err := tx.QueryRow(ctx, lockReceiptForAttemptSQL, job.Args.ReceiptID, job.ID).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && receiptState(state) != statePending) {
		return river.JobCancel(ErrAttempt)
	}
	if err != nil {
		return err
	}

	var conflictFree bool
	err = tx.QueryRow(ctx, checkActiveAttemptConflictFreeSQL, attemptArgs(job)).Scan(&conflictFree)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !conflictFree) {
		return river.JobCancel(ErrAttempt)
	}
	return err
}

func finalizeAttemptTx(ctx context.Context, tx pgx.Tx, job *river.Job[Args], decision Decision) error {
	var nextState receiptState
	switch decision.kind {
	case decisionCompleted:
		nextState = stateCompleted
	case decisionBlocked:
		nextState = stateBlocked
	default:
		return errInvalidDecision
	}

	tag, err := tx.Exec(ctx, finalizeReceiptSQL,
		job.Args.ReceiptID, job.ID, string(nextState), decision.outcome, decision.blockedReason, decision.reference)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrAttempt
	}
	err = enqueue.CompleteTx(ctx, tx, job)
	if errors.Is(err, enqueue.ErrInactive) {
		return ErrAttempt
	}
	return err
}
