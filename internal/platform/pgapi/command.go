package pgapi

import (
	"context"
	"errors"
	"os"

	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func Command[C any](owner string, run func(context.Context, C) error) {
	command(owner, "", run)
}

func command[C any](owner, file string, run func(context.Context, C) error) {
	service.RunConfigured(owner, file, run, func(err error) {
		proc.ReportFailure(os.Stderr, owner, err, Failure)
	})
}

func Failure(err error) (phase, cause string) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return "startup", startupCause(failure.Primary)
	}
	if shutdown := proc.ShutdownCause(err, web.ErrDrainTimeout); shutdown != nil {
		return "shutdown", shutdown.Error()
	}
	if errors.Is(err, web.ErrServe) {
		return "serve", web.ErrServe.Error()
	}
	return "startup", startupCause(err)
}

func startupCause(err error) string {
	if errors.Is(err, postgres.ErrTarget) {
		return postgres.ErrTarget.Error()
	}
	if pgconn.Timeout(err) && !errors.Is(err, context.Canceled) {
		return "postgres_timeout"
	}
	if diagnostic, ok := httpassembly.StartupCause(err); ok {
		return diagnostic
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout"
	case postgres.Unavailable:
		return "postgres_unavailable"
	default:
		return "unexpected_error"
	}
}
