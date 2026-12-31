package producer_test

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

var ErrRevision = errors.New("estimate revision is no longer available")

type Review struct {
	EstimateID string `json:"estimate_id"`
	Revision   int64  `json:"revision"`
}

type Confirmation struct {
	Number      int64 `json:"number"`
	AmountMinor int64 `json:"amount_minor"`
	Replayed    bool  `json:"-"`
}

type Notice struct {
	Number int64 `json:"number"`
}

func (Notice) Kind() string                 { return "estimate_approved_v1" }
func (Notice) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "notices"} }

func ApproveAndReadWithinRetention(ctx context.Context, service Service, employee Employee, key string, review Review) (Confirmation, Card, error) {
	confirmed, err := service.Approve(ctx, employee, key, review)
	if errors.Is(err, postgres.ErrCommitUnknown) && ctx.Err() == nil {
		unknown := err
		confirmed, err = service.Approve(ctx, employee, key, review)
		if err != nil {
			return Confirmation{}, Card{}, errors.Join(unknown, err)
		}
	}
	if err != nil {
		return Confirmation{}, Card{}, err
	}
	card, err := service.Current(ctx, employee, review.EstimateID)
	return confirmed, card, err
}

func checkApproval(employee Employee, key string, review Review) error {
	if !employee.Valid() {
		return command.ErrDenied
	}
	if !strict.ValidUUID(key) || !strict.ValidUUID(review.EstimateID) || review.Revision <= 0 {
		return command.ErrInvalid
	}
	return nil
}

func (s Service) Approve(parent context.Context, employee Employee, key string, review Review) (Confirmation, error) {
	if err := checkApproval(employee, key, review); err != nil {
		return Confirmation{}, err
	}
	confirmed, outcome, err := command.RunHistory(parent, s.db, command.History[Confirmation]{
		Scope: idempotency.Scope{TenantID: employee.TenantID, PrincipalID: employee.ID, Operation: "estimates.approve", Key: key},
		Lookup: func(ctx context.Context, conn *pgx.Conn) (Confirmation, bool, error) {
			return previousApproval(ctx, conn, employee, key, review)
		},
		DecideTx: func(ctx context.Context, tx pgx.Tx) (Confirmation, postgres.Decision, error) {
			return approveTx(ctx, tx, s.jobs, employee, key, review)
		},
	})
	if err != nil {
		return Confirmation{}, err
	}
	confirmed.Replayed = outcome.IsReplay()
	return confirmed, nil
}

type StagedApproval struct {
	Number   int64
	Inserted bool
}

func StageApproval(ctx context.Context, tx pgx.Tx, jobs *river.Client[pgx.Tx], employee Employee, key string, review Review) (StagedApproval, error) {
	if err := checkApproval(employee, key, review); err != nil {
		return StagedApproval{}, err
	}
	if tx == nil || jobs == nil {
		return StagedApproval{}, command.ErrInvalid
	}
	saved, found, err := previousApproval(ctx, tx, employee, key, review)
	if err != nil {
		return StagedApproval{}, err
	}
	if found {
		return StagedApproval{Number: saved.Number}, nil
	}
	result, decision, err := approveTx(ctx, tx, jobs, employee, key, review)
	if err != nil {
		return StagedApproval{}, err
	}
	return StagedApproval{Number: result.Number, Inserted: decision == postgres.CommitChanges}, nil
}

func previousApproval(ctx context.Context, q idempotency.RowQuerier, employee Employee, key string, review Review) (Confirmation, bool, error) {
	var saved Confirmation
	var original Review
	var allowed bool
	err := q.QueryRow(ctx, `SELECT a.number, a.amount_minor, a.estimate_id::text, a.revision,
  EXISTS (SELECT FROM app.estimate_access g
   WHERE g.tenant_id = a.tenant_id AND g.estimate_id = a.estimate_id
    AND g.employee_id = a.employee_id AND g.can_approve)
  FROM app.estimate_approvals a
  WHERE a.tenant_id = $1 AND a.employee_id = $2 AND a.request_key = $3`,
		employee.TenantID, employee.ID, key).Scan(&saved.Number, &saved.AmountMinor, &original.EstimateID, &original.Revision, &allowed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return Confirmation{}, false, nil
	case err != nil:
		return Confirmation{}, false, err
	case !allowed:
		return Confirmation{}, true, command.ErrDenied
	case original != review:
		return Confirmation{}, true, idempotency.ErrMismatch
	}
	return saved, true, nil
}

func approveTx(ctx context.Context, tx pgx.Tx, jobs *river.Client[pgx.Tx], employee Employee, key string, review Review) (Confirmation, postgres.Decision, error) {
	var candidate Confirmation
	var revision int64
	err := tx.QueryRow(ctx, `SELECT e.revision,e.amount_minor FROM app.estimates e
  JOIN app.estimate_access g ON g.tenant_id = e.tenant_id AND g.estimate_id = e.id
  WHERE e.tenant_id = $1 AND g.employee_id = $2 AND e.id = $3 AND g.can_approve
  FOR SHARE OF g,e`,
		employee.TenantID, employee.ID, review.EstimateID).Scan(&revision, &candidate.AmountMinor)
	if errors.Is(err, pgx.ErrNoRows) {
		return Confirmation{}, 0, command.ErrDenied
	}
	if err != nil {
		return Confirmation{}, 0, err
	}
	if revision == review.Revision {
		err = tx.QueryRow(ctx, `INSERT INTO app.estimate_approvals
   (tenant_id, employee_id, request_key, estimate_id, revision, amount_minor)
   VALUES ($1, $2, $3, $4, $5, $6)
   ON CONFLICT DO NOTHING RETURNING number`,
			employee.TenantID, employee.ID, key, review.EstimateID, revision, candidate.AmountMinor).Scan(&candidate.Number)
		if err == nil {
			_, err = jobs.InsertTx(ctx, tx, Notice{Number: candidate.Number}, nil)
			return candidate, postgres.CommitChanges, command.Required(err)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Confirmation{}, 0, err
		}
	}
	saved, found, err := previousApproval(ctx, tx, employee, key, review)
	if err == nil && !found {
		return Confirmation{}, 0, ErrRevision
	}
	return saved, postgres.ReturnExisting, err
}
