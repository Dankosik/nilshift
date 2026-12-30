package pghttp

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

func Problems(fallback func(http.ResponseWriter, error)) func(context.Context, http.ResponseWriter, error) {
	if fallback == nil {
		fallback = web.Error
	}
	return func(ctx context.Context, w http.ResponseWriter, err error) {
		if err != nil && !Handle(ctx, w, err) {
			fallback(w, err)
		}
	}
}

func Handle(ctx context.Context, w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	kind, _ := postgres.Classify(context.WithoutCancel(ctx), err)
	switch {
	case command.IsOutcomeUnknown(err):
		web.OutcomeUnknown(w)
	case errors.Is(err, command.ErrDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, idempotency.ErrMismatch):
		web.IdempotencyPayloadMismatch(w)
	case errors.Is(err, idempotency.ErrInProgress):
		web.IdempotencyInProgress(w)
	case errors.Is(ctx.Err(), context.Canceled):
		return true
	case errors.Is(err, httpcommand.ErrKey):
		web.Problem(w, http.StatusBadRequest)
	case kind == postgres.Timeout:
		web.Problem(w, http.StatusGatewayTimeout)
	case kind == postgres.Unavailable, kind == postgres.Target,
		errors.Is(err, postgres.ErrCommitAborted), errors.Is(err, command.ErrEffectFailed):
		web.DependencyUnavailable(w)
	default:
		return false
	}
	return true
}
