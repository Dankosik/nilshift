package pgapi

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Command[C any](owner string, run func(context.Context, C) error) {
	service.RunConfigured(owner, "", run, func(err error) {
		phase, cause := Failure(err)
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s", owner, phase, cause)
		if failure, ok := errors.AsType[*proc.StartupError](err); ok {
			_, secondary := Failure(failure.Cleanup)
			fmt.Fprint(os.Stderr, " cleanup=", secondary)
		}
		fmt.Fprintln(os.Stderr)
	})
}

func Failure(err error) (phase, cause string) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return "startup", startupCause(failure.Primary)
	}
	switch {
	case errors.Is(err, web.ErrDrainTimeout):
		return "shutdown", web.ErrDrainTimeout.Error()
	case errors.Is(err, proc.ErrDrain):
		return "shutdown", proc.ErrDrain.Error()
	case errors.Is(err, proc.ErrCleanupTimeout):
		return "shutdown", proc.ErrCleanupTimeout.Error()
	case errors.Is(err, proc.ErrCleanup):
		return "shutdown", proc.ErrCleanup.Error()
	case errors.Is(err, web.ErrServe):
		return "serve", web.ErrServe.Error()
	default:
		return "startup", startupCause(err)
	}
}

func startupCause(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case pgconn.Timeout(err):
		return "postgres_timeout"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	for _, known := range []error{postgres.ErrTarget, web.ErrTrust, web.ErrListen, proc.ErrAssembly, proc.ErrRegistration} {
		if errors.Is(err, known) {
			return known.Error()
		}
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
