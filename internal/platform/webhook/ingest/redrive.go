package ingest

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var (
	ErrReview = errors.New("webhook_review_denied")
	ErrActive = errors.New("webhook_job_active")
)

type Action string

const (
	Retry  Action = "retry"
	Resume Action = "resume"
	Close  Action = "close"
)

type Review struct {
	OperationID, ReceiptID, EvidenceID, ConflictID string
	Action                                         Action
}

type Effect string

const (
	Absent       Effect = "absent"
	Matched      Effect = "already_applied"
	Disputed     Effect = "disputed"
	Insufficient Effect = "insufficient"
	Unbound      Effect = "unbound"
)

type Assessment struct {
	Effect    Effect
	Reference string
}

type AssessTx func(context.Context, pgx.Tx) (Assessment, error)

const authorized = ` FROM app.webhook_events e JOIN app.webhook_operators o USING(source_id)
    WHERE e.id=$1 AND e.source_id=$2 AND o.login=session_user AND current_user=session_user`

func Redrive(ctx context.Context, pool *pgxpool.Pool, sourceID string, review Review, prepare func(Receipt) (AssessTx, error)) (string, error) {
	if pool == nil || sourceID == "" || prepare == nil || !strict.ValidUUID(review.OperationID) ||
		!strict.ValidUUID(review.ReceiptID) || !strict.ValidUUID(review.EvidenceID) ||
		(review.ConflictID != "" && (!strict.ValidUUID(review.ConflictID) || review.Action == Retry)) ||
		(review.Action != Retry && review.Action != Resume && review.Action != Close) {
		return "", ErrReview
	}
	r := Receipt{ID: review.ReceiptID, SourceID: sourceID}
	err := pool.QueryRow(ctx, `SELECT provider_event_id,event_type,occurred_at,projection_version,projection`+authorized,
		r.ID, r.SourceID).Scan(&r.EventID, &r.Type, &r.OccurredAt, &r.Version, &r.Projection)
	if errors.Is(err, pgx.ErrNoRows) || postgres.IsInsufficientPrivilege(err) {
		return "", ErrReview
	}
	if err != nil {
		return "", err
	}
	if decision, err := review.replay(ctx, pool); err != nil || decision != "" {
		return decision, err
	}
	assess, err := prepare(r)
	if err != nil {
		return "", err
	}
	if assess == nil {
		return "", ErrReview
	}
	var decision string
	err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
		var err error
		decision, err = review.record(ctx, tx, sourceID, assess)
		return err
	})
	if err != nil {
		return "", err
	}
	return decision, nil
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

func (r Review) record(ctx context.Context, tx pgx.Tx, sourceID string, assess AssessTx) (string, error) {
	var state string
	var jobID int64
	err := tx.QueryRow(ctx, `SELECT state,coalesce(river_job_id,0)`+authorized+` FOR UPDATE OF e`, r.ReceiptID, sourceID).Scan(&state, &jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrReview
	}
	if err != nil {
		return "", err
	}
	decision, err := r.replay(ctx, tx)
	if err != nil || decision != "" {
		return decision, err
	}
	if !r.permitted(state) {
		return "", ErrReview
	}
	missing, err := r.checkPriorJob(ctx, tx, jobID)
	if err != nil {
		return "", err
	}
	open, err := r.resolve(ctx, tx)
	if err != nil {
		return "", err
	}
	switch {
	case state == "completed":
		decision = "operator_closed"
	case open:
		decision = "conflict"
	default:
		assessment, err := assess(ctx, tx)
		if err != nil {
			return "", err
		}
		decision, jobID, err = r.apply(ctx, tx, jobID, missing, assessment)
		if err != nil {
			return "", err
		}
	}
	err = tx.QueryRow(ctx, `INSERT INTO app.webhook_actions
        (operation_id,receipt_id,conflict_id,evidence_id,action,decision,river_job_id)
        VALUES($1,$2,nullif($3,'')::uuid,$4,$5,$6,nullif($7::bigint,0)) RETURNING decision`, r.OperationID,
		r.ReceiptID, r.ConflictID, r.EvidenceID, r.Action, decision, jobID).Scan(&decision)
	return decision, err
}

func (r Review) replay(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
},
) (string, error) {
	var decision string
	var same bool
	err := db.QueryRow(ctx, `SELECT decision, receipt_id=$2 AND evidence_id=$3 AND action=$4
        AND conflict_id IS NOT DISTINCT FROM nullif($5,'')::uuid AND actor=session_user
        FROM app.webhook_actions WHERE operation_id=$1`, r.OperationID, r.ReceiptID, r.EvidenceID, r.Action, r.ConflictID).Scan(&decision, &same)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !same {
		return "", ErrReview
	}
	return decision, nil
}

func (r Review) checkPriorJob(ctx context.Context, tx pgx.Tx, id int64) (missing bool, err error) {
	var state rivertype.JobState
	var matches bool
	err = tx.QueryRow(ctx, `SELECT state,kind=$2 AND queue=$3 AND args=jsonb_build_object('receipt_id',$4::text)
        FROM app.river_job WHERE id=$1 FOR UPDATE`, id, Kind, Queue, r.ReceiptID).Scan(&state, &matches)
	if errors.Is(err, pgx.ErrNoRows) {
		var other bool
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM app.river_job WHERE kind=$1 AND args->>'receipt_id'=$2
            AND state NOT IN ('cancelled','discarded','completed'))`, Kind, r.ReceiptID).Scan(&other)
		if other {
			return false, ErrActive
		}
		return true, err
	}
	if err != nil {
		return false, err
	}
	if !matches {
		return false, ErrReview
	}
	switch state {
	case rivertype.JobStateCancelled, rivertype.JobStateDiscarded:
		return false, nil
	case rivertype.JobStateCompleted:
		if r.Action == Retry {
			return false, ErrReview
		}
		return false, nil
	default:
		return false, ErrActive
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

func (r Review) apply(ctx context.Context, tx pgx.Tx, id int64, missing bool, a Assessment) (string, int64, error) {
	decision := string(a.Effect)
	state := "blocked"
	switch {
	case a.Effect == Matched:
		if !strict.ValidUUID(a.Reference) {
			return "", 0, ErrReview
		}
		state = "completed"
	case r.Action == Close:
		state, decision = "completed", "operator_closed"
	case a.Effect == Absent:
		var err error
		decision, id, err = r.retryOrReplaceTx(ctx, tx, id, missing)
		if err != nil {
			return "", 0, err
		}
		state = "pending"
	case a.Effect == Disputed || a.Effect == Unbound || a.Effect == Insufficient:
	default:
		return "", 0, ErrReview
	}
	tag, err := tx.Exec(ctx, `UPDATE app.webhook_events SET state=$2,
        blocked_reason=CASE WHEN $2='blocked' THEN $3 END,
        outcome=CASE WHEN $2='completed' THEN $3 END,
        completed_at=CASE WHEN $2='completed' THEN clock_timestamp() END,
        reference=nullif($4,''),river_job_id=nullif($5::bigint,0) WHERE id=$1`, r.ReceiptID, state, decision, a.Reference, id)
	if err != nil {
		return "", 0, err
	}
	if tag.RowsAffected() != 1 {
		return "", 0, ErrReview
	}
	return decision, id, nil
}

func (r Review) retryOrReplaceTx(ctx context.Context, tx pgx.Tx, priorID int64, missing bool) (decision string, jobID int64, err error) {
	client, err := enqueue.NewInserter()
	if err != nil {
		return "", 0, err
	}
	if missing {
		result, err := client.InsertTx(ctx, tx, Args{ReceiptID: r.ReceiptID}, nil)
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
