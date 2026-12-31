package producer_test

import (
	"context"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/service/strict"
)

func requireManager(ctx context.Context, q idempotency.RowQuerier, employee Employee, id string) error {
	var allowed bool
	err := q.QueryRow(ctx, `SELECT can_manage FROM app.estimate_access
				WHERE tenant_id=$1 AND employee_id=$2 AND estimate_id=$3 FOR SHARE`,
		employee.TenantID, employee.ID, id).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && !allowed {
		return command.ErrDenied
	}
	return err
}

type Revocation struct {
	EstimateID string `json:"estimate_id"`
	EmployeeID string `json:"employee_id"`
}

func (r Revocation) valid() bool {
	return strict.ValidUUID(r.EstimateID) && strict.ValidUUID(r.EmployeeID)
}

func revokeCommand(operation string) command.JSON[Revocation, Revocation] {
	return command.JSON[Revocation, Revocation]{
		Operation: operation,
		Format:    idempotency.JSON[Revocation, Revocation]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusOK},
		Equal:     command.EqualValues[Revocation],
	}
}

var revoke = revokeCommand("estimates.revoke")

const deleteMembership = `DELETE FROM app.estimate_access
	WHERE tenant_id=$1 AND estimate_id=$2 AND employee_id=$3`

func (s Service) Revoke(ctx context.Context, employee Employee, key string, target Revocation) (command.Result[Revocation], error) {
	return s.revokeAccess(ctx, employee, key, target, revoke, deleteMembership)
}

func (s Service) revokeAccess(ctx context.Context, employee Employee, key string, target Revocation,
	action command.JSON[Revocation, Revocation], statement string,
) (command.Result[Revocation], error) {
	if !employee.Valid() {
		return command.Result[Revocation]{}, command.ErrDenied
	}
	if !target.valid() {
		return command.Result[Revocation]{}, command.ErrInvalid
	}
	return action.Do(ctx, s.db, command.Attempt[Revocation, Revocation]{
		TenantID: employee.TenantID, PrincipalID: employee.ID, Key: key,
		Intent: target, Candidate: target,
		ApplyTx: func(ctx context.Context, tx pgx.Tx, input, _ Revocation, _ time.Time) error {
			if err := requireManager(ctx, tx, employee, input.EstimateID); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, statement, employee.TenantID, input.EstimateID, input.EmployeeID)
			return err
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, saved Revocation) (Revocation, error) {
			if !saved.valid() {
				return Revocation{}, idempotency.ErrUnresolved
			}
			return saved, requireManager(ctx, q, employee, saved.EstimateID)
		},
	})
}

type Revision struct {
	EstimateID  string `json:"estimate_id"`
	Revision    int64  `json:"revision"`
	AmountMinor int64  `json:"amount_minor"`
}

var revise = command.JSON[Revision, Revision]{
	Operation: "estimates.revise",
	Format:    idempotency.JSON[Revision, Revision]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
	Equal:     command.EqualValues[Revision],
}

func (s Service) Revise(ctx context.Context, employee Employee, key string, change Revision) (command.Result[Revision], error) {
	if !employee.Valid() {
		return command.Result[Revision]{}, command.ErrDenied
	}
	if !strict.ValidUUID(change.EstimateID) || change.Revision <= 0 || change.Revision == math.MaxInt64 || change.AmountMinor < 0 {
		return command.Result[Revision]{}, command.ErrInvalid
	}
	next := change
	next.Revision++
	return revise.Do(ctx, s.db, command.Attempt[Revision, Revision]{
		TenantID: employee.TenantID, PrincipalID: employee.ID, Key: key,
		Intent: change, Candidate: next,
		ApplyTx: func(ctx context.Context, tx pgx.Tx, input, result Revision, _ time.Time) error {
			if err := requireManager(ctx, tx, employee, input.EstimateID); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `UPDATE app.estimates SET revision=$4,amount_minor=$5
				WHERE tenant_id=$1 AND id=$2 AND revision=$3`, employee.TenantID, input.EstimateID, input.Revision, result.Revision, result.AmountMinor)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrRevision
			}
			return nil
		},
		LoadAuthorizedIntent: func(ctx context.Context, q idempotency.RowQuerier, saved Revision) (Revision, error) {
			if !strict.ValidUUID(saved.EstimateID) || saved.Revision < 2 || saved.AmountMinor < 0 {
				return Revision{}, idempotency.ErrUnresolved
			}
			saved.Revision--
			return saved, requireManager(ctx, q, employee, saved.EstimateID)
		},
	})
}
