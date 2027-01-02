package pghttp

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/web"
)

// Problems returns a web.ActorPolicy Problem handler that maps platform
// idempotency, command, and PostgreSQL failures via Handle before delegating
// remaining errors to web.ErrorWith(w, err, fallback).
func Problems(fallback func(http.ResponseWriter, error)) func(context.Context, http.ResponseWriter, error) {
	return func(ctx context.Context, w http.ResponseWriter, err error) {
		if err != nil && !Handle(ctx, w, err) {
			web.ErrorWith(w, err, fallback)
		}
	}
}

// Handle writes an RFC 9457 problem response for recognized command, receipt,
// and PostgreSQL failures and reports whether err was handled. Precedence order:
//  1. command.IsOutcomeUnknown -> web.OutcomeUnknown
//  2. command.ErrDenied -> 403 Forbidden
//  3. idempotency.ErrMismatch -> web.IdempotencyPayloadMismatch
//  4. idempotency.ErrInProgress -> web.IdempotencyInProgress
//  5. httpcommand.ErrKey -> 400 Bad Request
//  6. postgres.Timeout -> 504 Gateway Timeout
//  7. postgres.Unavailable, postgres.Target, postgres.ErrCommitAborted, or
//     command.ErrEffectFailed -> web.DependencyUnavailable
//  8. all wrapped causes are context.Canceled -> web.RequestCanceled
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
	case errors.Is(err, httpcommand.ErrKey):
		web.Problem(w, http.StatusBadRequest)
	case kind == postgres.Timeout:
		web.Problem(w, http.StatusGatewayTimeout)
	case kind == postgres.Unavailable, kind == postgres.Target,
		errors.Is(err, postgres.ErrCommitAborted), errors.Is(err, command.ErrEffectFailed):
		web.DependencyUnavailable(w)
	case onlyCanceled(err):
		web.RequestCanceled(w)
	default:
		return false
	}
	return true
}

func onlyCanceled(err error) bool {
	return ctxerr.All(err, func(cause error) bool {
		return errors.Is(cause, context.Canceled)
	})
}
