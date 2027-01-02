package pgrun

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

func Failure(err, drainTimeout error) (phase, cause string) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok && failure != nil {
		_, primary := Failure(failure.Primary, drainTimeout)
		return "startup", primary
	}
	if shutdown := proc.ShutdownCause(err, drainTimeout); shutdown != nil {
		return "shutdown", shutdown.Error()
	}
	if errors.Is(err, service.ErrServe) {
		return "serve", service.ErrServe.Error()
	}
	return "startup", startupCause(err)
}

func startupCause(err error) string {
	if errors.Is(err, postgres.ErrTarget) {
		return postgres.ErrTarget.Error()
	}
	if postgres.IsConnectionTimeout(err) && !errors.Is(err, context.Canceled) {
		return "postgres_timeout"
	}
	if diagnostic, ok := proc.ServerStartupCause(err); ok {
		return diagnostic
	}
	return postgres.StartupCause(err)
}
