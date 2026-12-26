package svc

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

var (
	ErrAdmissionClosed       = errors.New("ticket export admission closed")
	ErrForbidden             = errors.New("tickets operation forbidden")
	ErrInvalid               = errors.New("invalid tickets request")
	ErrNotFound              = errors.New("tickets resource not found")
	ErrDependencyTimeout     = errors.New("tickets database timed out")
	ErrDependencyUnavailable = errors.New("tickets database unavailable")
	errQuery                 = errors.New("tickets query failed")
)

func mapError(ctx context.Context, err error) postgres.Result {
	switch {
	case errors.Is(err, ErrAdmissionClosed):
		return postgres.Result{Outcome: "unavailable", Cause: "admission_closed", Err: ErrAdmissionClosed}
	case errors.Is(err, ErrForbidden):
		return postgres.Result{Outcome: "denied", Cause: "denied", Err: ErrForbidden}
	case errors.Is(err, ErrVersionConflict):
		return postgres.Result{Outcome: "conflict", Cause: "version_conflict", Err: ErrVersionConflict}
	case errors.Is(err, ErrUnassigned):
		return postgres.Result{Outcome: "conflict", Cause: "unassigned", Err: ErrUnassigned}
	case errors.Is(err, ErrAssigneeUnchanged):
		return postgres.Result{Outcome: "conflict", Cause: "assignee_unchanged", Err: ErrAssigneeUnchanged}
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, ErrNotFound):
		return postgres.Result{Outcome: "not_found", Cause: "not_found", Err: ErrNotFound}
	case errors.Is(err, idempotency.ErrUnresolved):
		return postgres.Result{Outcome: "outcome_unknown", Cause: "unresolved", Err: idempotency.ErrUnresolved}
	case errors.Is(err, idempotency.ErrMismatch):
		return postgres.Result{Outcome: "mismatch", Cause: "mismatch", Err: idempotency.ErrMismatch}
	}
	kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
	result := postgres.Result{Outcome: outcome, Cause: cause}
	switch kind {
	case postgres.Canceled:
		result.Err = context.Canceled
	case postgres.Timeout:
		result.Err = ErrDependencyTimeout
	case postgres.Unavailable:
		result.Err = ErrDependencyUnavailable
	case postgres.Target:
		result.Err = postgres.ErrTarget
	default:
		result.Err = errQuery
	}
	return result
}
