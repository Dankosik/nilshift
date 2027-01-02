package ingest

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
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

type reviewDecision string

const (
	decisionRetried        reviewDecision = "retried"
	decisionReplaced       reviewDecision = "replaced"
	decisionOperatorClosed reviewDecision = "operator_closed"
	decisionConflict       reviewDecision = "conflict"
)

const (
	lockReceiptForOperatorSQL = `SELECT e.state, coalesce(e.river_job_id, 0)
		FROM app.webhook_events e
		JOIN app.webhook_operators o USING (source_id)
		WHERE e.id = $1
			AND e.source_id = $2
			AND o.login = session_user
			AND current_user = session_user
		FOR UPDATE OF e`

	selectRecordedActionSQL = `SELECT decision,
			coalesce(river_job_id, 0),
			receipt_id = $2
				AND evidence_id = $3
				AND action = $4
				AND conflict_id IS NOT DISTINCT FROM nullif($5, '')::uuid
				AND actor = session_user
		FROM app.webhook_actions
		WHERE operation_id = $1`

	insertWebhookActionSQL = `INSERT INTO app.webhook_actions
		(operation_id, receipt_id, conflict_id, evidence_id, action, decision, river_job_id)
		VALUES ($1, $2, nullif($3, '')::uuid, $4, $5, $6, nullif($7::bigint, 0))
		RETURNING decision, coalesce(river_job_id, 0)`

	lockPriorJobSQL = `SELECT state, max_attempts - attempt, ` + jobIdentitySQL + `
		FROM app.river_job
		WHERE id = @job
		FOR UPDATE`

	existsActiveReceiptJobSQL = `SELECT EXISTS (
			SELECT FROM app.river_job
			WHERE kind = $1
				AND args->>'receipt_id' = $2
				AND state NOT IN (` + enqueue.TerminalStatesSQL + `)
		)`

	resolveWebhookConflictSQL = `UPDATE app.webhook_conflicts
		SET resolved_by = session_user,
			resolution = $3,
			evidence = $4,
			resolved_at = clock_timestamp()
		WHERE receipt_id = $1 AND id = $2 AND resolved_at IS NULL`

	existsOpenConflictSQL = `SELECT EXISTS (
			SELECT FROM app.webhook_conflicts
			WHERE receipt_id = $1 AND resolved_at IS NULL
		)`

	closeReceiptByOperatorSQL = `UPDATE app.webhook_events
		SET state = 'completed',
			blocked_reason = NULL,
			outcome = 'operator_closed',
			completed_at = clock_timestamp()
		WHERE id = $1`

	reopenReceiptForJobSQL = `UPDATE app.webhook_events
		SET state = 'pending',
			blocked_reason = NULL,
			river_job_id = $2
		WHERE id = $1`
)

// Review carries an operator's idempotent recovery request for one receipt and
// optional conflict row. OperationID, ReceiptID, EvidenceID, and any non-empty
// ConflictID must be valid UUIDs.
type Review struct {
	OperationID string
	ReceiptID   string
	EvidenceID  string
	ConflictID  string
	Action      Action
}

// ReviewResult reports the recorded audit decision and associated River job ID
// (if any) from Redrive.
type ReviewResult struct {
	Decision   string
	RiverJobID int64
}

type jobRecoveryPlan struct {
	replace     bool
	maxAttempts int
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

func (r Review) permittedForState(state receiptState) bool {
	switch state {
	case statePending:
		return r.Action == Retry
	case stateBlocked:
		return r.Action == Resume || r.Action == Close
	case stateCompleted:
		return r.Action == Close && r.ConflictID != ""
	default:
		return false
	}
}

func (r Review) redriveTx(ctx context.Context, tx pgx.Tx, sourceID string) (ReviewResult, error) {
	state, jobID, err := r.lockAuthorizedReceiptTx(ctx, tx, sourceID)
	if err != nil {
		return ReviewResult{}, err
	}
	if replayed, found, err := r.lookupReplayTx(ctx, tx); err != nil || found {
		return replayed, err
	}
	if !r.permittedForState(state) {
		return ReviewResult{}, ErrReview
	}
	decision, nextJobID, err := r.applyTransitionTx(ctx, tx, state, jobID)
	if err != nil {
		return ReviewResult{}, err
	}
	return r.recordActionTx(ctx, tx, decision, nextJobID)
}

func (r Review) lockAuthorizedReceiptTx(ctx context.Context, tx pgx.Tx, sourceID string) (receiptState, int64, error) {
	var rawState string
	var jobID int64
	err := tx.QueryRow(ctx, lockReceiptForOperatorSQL, r.ReceiptID, sourceID).Scan(&rawState, &jobID)
	if errors.Is(err, pgx.ErrNoRows) || postgres.IsInsufficientPrivilege(err) {
		return "", 0, ErrReview
	}
	if err != nil {
		return "", 0, err
	}
	return receiptState(rawState), jobID, nil
}

func (r Review) lookupReplayTx(ctx context.Context, tx pgx.Tx) (ReviewResult, bool, error) {
	var result ReviewResult
	var matches bool
	err := tx.QueryRow(ctx, selectRecordedActionSQL,
		r.OperationID, r.ReceiptID, r.EvidenceID, string(r.Action), r.ConflictID).
		Scan(&result.Decision, &result.RiverJobID, &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReviewResult{}, false, nil
	}
	if err != nil {
		return ReviewResult{}, false, err
	}
	if !matches {
		return ReviewResult{}, false, ErrReview
	}
	return result, true, nil
}

func (r Review) applyTransitionTx(ctx context.Context, tx pgx.Tx, state receiptState, jobID int64) (reviewDecision, int64, error) {
	plan, err := r.planJobRecoveryTx(ctx, tx, jobID)
	if err != nil {
		return "", 0, err
	}
	conflictsRemain, err := r.resolveConflictTx(ctx, tx)
	if err != nil {
		return "", 0, err
	}

	switch {
	case conflictsRemain:
		return decisionConflict, jobID, nil
	case state == stateCompleted:
		return decisionOperatorClosed, jobID, nil
	case r.Action == Close:
		if err := r.closeReceiptTx(ctx, tx); err != nil {
			return "", 0, err
		}
		return decisionOperatorClosed, jobID, nil
	default:
		decision, nextJobID, err := r.scheduleJobTx(ctx, tx, jobID, plan)
		if err != nil {
			return "", 0, err
		}
		if err := r.reopenReceiptTx(ctx, tx, nextJobID); err != nil {
			return "", 0, err
		}
		return decision, nextJobID, nil
	}
}

func (r Review) planJobRecoveryTx(ctx context.Context, tx pgx.Tx, jobID int64) (jobRecoveryPlan, error) {
	var state rivertype.JobState
	var remaining int
	var matches bool
	err := tx.QueryRow(ctx, lockPriorJobSQL, pgx.StrictNamedArgs{
		"job":     jobID,
		"kind":    Kind,
		"queue":   Queue,
		"receipt": r.ReceiptID,
	}).Scan(&state, &remaining, &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		var otherActive bool
		err = tx.QueryRow(ctx, existsActiveReceiptJobSQL, Kind, r.ReceiptID).Scan(&otherActive)
		if err != nil {
			return jobRecoveryPlan{}, err
		}
		if otherActive {
			return jobRecoveryPlan{}, ErrActive
		}
		return jobRecoveryPlan{replace: true, maxAttempts: enqueue.MaxAttempts}, nil
	}
	if err != nil {
		return jobRecoveryPlan{}, err
	}
	if !matches {
		return jobRecoveryPlan{}, ErrReview
	}

	switch state {
	case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		return jobRecoveryPlan{replace: false}, nil
	case rivertype.JobStateCompleted:
		if r.Action == Retry {
			return jobRecoveryPlan{}, ErrReview
		}
		return jobRecoveryPlan{replace: true, maxAttempts: max(1, remaining)}, nil
	default:
		return jobRecoveryPlan{}, ErrActive
	}
}

func (r Review) resolveConflictTx(ctx context.Context, tx pgx.Tx) (bool, error) {
	if r.ConflictID != "" {
		tag, err := tx.Exec(ctx, resolveWebhookConflictSQL,
			r.ReceiptID, r.ConflictID, string(r.Action), r.EvidenceID)
		if err != nil {
			return false, err
		}
		if tag.RowsAffected() != 1 {
			return false, ErrReview
		}
	}
	var open bool
	err := tx.QueryRow(ctx, existsOpenConflictSQL, r.ReceiptID).Scan(&open)
	if err != nil {
		return false, err
	}
	if open && r.ConflictID == "" {
		return false, ErrReview
	}
	return open, nil
}

func (r Review) closeReceiptTx(ctx context.Context, tx pgx.Tx) error {
	tag, err := tx.Exec(ctx, closeReceiptByOperatorSQL, r.ReceiptID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReview
	}
	return nil
}

func (r Review) reopenReceiptTx(ctx context.Context, tx pgx.Tx, jobID int64) error {
	tag, err := tx.Exec(ctx, reopenReceiptForJobSQL, r.ReceiptID, jobID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrReview
	}
	return nil
}

func (r Review) scheduleJobTx(ctx context.Context, tx pgx.Tx, priorJobID int64, plan jobRecoveryPlan) (reviewDecision, int64, error) {
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return "", 0, err
	}
	if plan.replace {
		inserted, err := inserter.InsertTx(ctx, tx, Args{ReceiptID: r.ReceiptID}, &river.InsertOpts{MaxAttempts: plan.maxAttempts})
		if err != nil {
			return "", 0, err
		}
		return decisionReplaced, inserted.Job.ID, nil
	}
	row, err := inserter.JobRetryTx(ctx, tx, priorJobID)
	if err != nil {
		return "", 0, err
	}
	if row == nil || row.ID != priorJobID || row.State != rivertype.JobStateAvailable {
		return "", 0, ErrReview
	}
	return decisionRetried, priorJobID, nil
}

func (r Review) recordActionTx(ctx context.Context, tx pgx.Tx, decision reviewDecision, jobID int64) (ReviewResult, error) {
	var result ReviewResult
	err := tx.QueryRow(ctx, insertWebhookActionSQL,
		r.OperationID, r.ReceiptID, r.ConflictID, r.EvidenceID, string(r.Action), string(decision), jobID).
		Scan(&result.Decision, &result.RiverJobID)
	return result, err
}
