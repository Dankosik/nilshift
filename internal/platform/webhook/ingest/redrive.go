package ingest

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var (
	// ErrReview indicates an invalid review request, unauthorized operator role, disallowed state transition, or mismatched operation replay.
	ErrReview = errors.New("webhook_review_denied")
	// ErrActive indicates an active non-terminal River job still owns the receipt.
	ErrActive = errors.New("webhook_job_active")
)

// Action names an operator recovery action on a webhook receipt or conflict.
type Action string

const (
	// Retry retries or replaces an inactive River job on a pending receipt with no open conflicts.
	Retry Action = "retry"
	// Resume resolves an optional conflict and returns a blocked receipt to pending with a runnable River job.
	Resume Action = "resume"
	// Close resolves an optional conflict and closes a blocked receipt (or resolves a conflict on a completed receipt) as operator_closed.
	Close Action = "close"
)

// Review carries an operator's idempotent recovery request for one receipt and
// optional conflict row. OperationID, ReceiptID, EvidenceID, and any non-empty
// ConflictID must be valid UUIDs.
type Review struct {
	OperationID, ReceiptID, EvidenceID, ConflictID string
	Action                                         Action
}

// ReviewResult reports the recorded audit decision and associated River job ID
// (if any) from Redrive.
type ReviewResult struct {
	Decision   string
	RiverJobID int64
}

// Redrive executes an audited, idempotent operator recovery action against
// app.webhook_events, app.webhook_conflicts, and app.webhook_actions for
// sourceID. The database session_user must be registered in
// app.webhook_operators for sourceID and equal current_user; replaying the
// same OperationID with identical parameters returns the recorded result.
func Redrive(ctx context.Context, pool *pgxpool.Pool, sourceID string, review Review) (ReviewResult, error) {
	if pool == nil || sourceID == "" || !review.valid() {
		return ReviewResult{}, ErrReview
	}
	var result ReviewResult
	err := postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		result, err = review.redriveTx(ctx, tx, sourceID)
		return err
	})
	if err != nil {
		return ReviewResult{}, err
	}
	return result, nil
}

func (r Review) valid() bool {
	if !strict.ValidUUID(r.OperationID) || !strict.ValidUUID(r.ReceiptID) || !strict.ValidUUID(r.EvidenceID) {
		return false
	}
	switch r.Action {
	case Retry:
		return r.ConflictID == ""
	case Resume, Close:
		return r.ConflictID == "" || strict.ValidUUID(r.ConflictID)
	default:
		return false
	}
}

func (r Review) permitted(state string) bool {
	switch state {
	case "pending":
		return r.Action == Retry
	case "blocked":
		return r.Action == Resume || r.Action == Close
	case "completed":
		return r.Action == Close && r.ConflictID != ""
	default:
		return false
	}
}

func (r Review) redriveTx(ctx context.Context, tx pgx.Tx, sourceID string) (ReviewResult, error) {
	var state string
	var jobID int64
	err := tx.QueryRow(ctx, `SELECT e.state,coalesce(e.river_job_id,0)
        FROM app.webhook_events e JOIN app.webhook_operators o USING(source_id)
        WHERE e.id=$1 AND e.source_id=$2 AND o.login=session_user AND current_user=session_user
        FOR UPDATE OF e`, r.ReceiptID, sourceID).Scan(&state, &jobID)
	if errors.Is(err, pgx.ErrNoRows) || postgres.IsInsufficientPrivilege(err) {
		return ReviewResult{}, ErrReview
	}
	if err != nil {
		return ReviewResult{}, err
	}
	result, err := r.replay(ctx, tx)
	if err != nil || result.Decision != "" {
		return result, err
	}
	if !r.permitted(state) {
		return ReviewResult{}, ErrReview
	}
	decision, jobID, err := r.transition(ctx, tx, state, jobID)
	if err != nil {
		return ReviewResult{}, err
	}
	err = tx.QueryRow(ctx, `INSERT INTO app.webhook_actions
        (operation_id,receipt_id,conflict_id,evidence_id,action,decision,river_job_id)
        VALUES($1,$2,nullif($3,'')::uuid,$4,$5,$6,nullif($7::bigint,0))
        RETURNING decision,coalesce(river_job_id,0)`, r.OperationID,
		r.ReceiptID, r.ConflictID, r.EvidenceID, r.Action, decision, jobID).Scan(&result.Decision, &result.RiverJobID)
	return result, err
}

func (r Review) transition(ctx context.Context, tx pgx.Tx, state string, jobID int64) (string, int64, error) {
	replacementAttempts, err := r.checkPriorJob(ctx, tx, jobID)
	if err != nil {
		return "", 0, err
	}
	conflictsRemain, err := r.resolve(ctx, tx)
	if err != nil {
		return "", 0, err
	}

	var decision string
	var tag pgconn.CommandTag
	switch {
	case conflictsRemain:
		return "conflict", jobID, nil
	case state == "completed":
		return "operator_closed", jobID, nil
	case r.Action == Close:
		decision = "operator_closed"
		tag, err = tx.Exec(ctx, `UPDATE app.webhook_events SET state='completed', blocked_reason=NULL,
            outcome='operator_closed', completed_at=clock_timestamp() WHERE id=$1`, r.ReceiptID)
	default:
		decision, jobID, err = r.retryOrReplaceTx(ctx, tx, jobID, replacementAttempts)
		if err != nil {
			return "", 0, err
		}
		tag, err = tx.Exec(ctx, `UPDATE app.webhook_events SET state='pending', blocked_reason=NULL,
            river_job_id=$2 WHERE id=$1`, r.ReceiptID, jobID)
	}
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() != 1 {
		return "", 0, ErrReview
	}
	return decision, jobID, nil
}

func (r Review) replay(ctx context.Context, db pgx.Tx) (ReviewResult, error) {
	var result ReviewResult
	var same bool
	err := db.QueryRow(ctx, `SELECT decision,coalesce(river_job_id,0),receipt_id=$2 AND evidence_id=$3 AND action=$4
        AND conflict_id IS NOT DISTINCT FROM nullif($5,'')::uuid AND actor=session_user
        FROM app.webhook_actions WHERE operation_id=$1`, r.OperationID, r.ReceiptID, r.EvidenceID, r.Action, r.ConflictID).
		Scan(&result.Decision, &result.RiverJobID, &same)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReviewResult{}, nil
	}
	if err != nil {
		return ReviewResult{}, err
	}
	if !same {
		return ReviewResult{}, ErrReview
	}
	return result, nil
}

func (r Review) checkPriorJob(ctx context.Context, tx pgx.Tx, id int64) (replacementAttempts int, err error) {
	var state rivertype.JobState
	var remaining int
	var matches bool
	err = tx.QueryRow(ctx, `SELECT state, max_attempts-attempt, `+jobMatch+`
        FROM app.river_job WHERE id=@job FOR UPDATE`, pgx.StrictNamedArgs{
		"job": id, "kind": Kind, "queue": Queue, "receipt": r.ReceiptID,
	}).Scan(&state, &remaining, &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		var other bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.river_job WHERE kind=$1 AND args->>'receipt_id'=$2
            AND state NOT IN (`+enqueue.TerminalStatesSQL+`))`, Kind, r.ReceiptID).Scan(&other)
		if other {
			return 0, ErrActive
		}
		return enqueue.MaxAttempts, err
	}
	if err != nil {
		return 0, err
	}
	if !matches {
		return 0, ErrReview
	}
	switch state {
	case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		return 0, nil
	case rivertype.JobStateCompleted:
		if r.Action == Retry {
			return 0, ErrReview
		}
		return max(1, remaining), nil
	default:
		return 0, ErrActive
	}
}

func (r Review) resolve(ctx context.Context, tx pgx.Tx) (bool, error) {
	if r.ConflictID != "" {
		tag, err := tx.Exec(ctx, `UPDATE app.webhook_conflicts SET resolved_by=session_user,
            resolution=$3,evidence=$4,resolved_at=clock_timestamp()
            WHERE receipt_id=$1 AND id=$2 AND resolved_at IS NULL`, r.ReceiptID, r.ConflictID, r.Action, r.EvidenceID)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() != 1 {
			return false, ErrReview
		}
	}
	var open bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM app.webhook_conflicts
        WHERE receipt_id=$1 AND resolved_at IS NULL)`, r.ReceiptID).Scan(&open)
	if open && r.ConflictID == "" {
		return false, ErrReview
	}
	return open, err
}

func (r Review) retryOrReplaceTx(ctx context.Context, tx pgx.Tx, priorID int64, replacementAttempts int) (decision string, jobID int64, err error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return "", 0, err
	}
	if replacementAttempts > 0 {
		result, err := client.InsertTx(ctx, tx, Args{ReceiptID: r.ReceiptID}, &river.InsertOpts{MaxAttempts: replacementAttempts})
		if err != nil {
			return "", 0, err
		}
		return "replaced", result.Job.ID, nil
	}
	row, err := client.JobRetryTx(ctx, tx, priorID)
	if err != nil {
		return "", 0, err
	}
	if row == nil || row.ID != priorID || row.State != rivertype.JobStateAvailable {
		return "", 0, ErrReview
	}
	return "retried", priorID, nil
}
