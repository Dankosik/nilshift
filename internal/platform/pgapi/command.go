package pgapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type startupFailure struct{ primary, cleanup error }

func (e *startupFailure) Error() string   { return "startup and cleanup failed" }
func (e *startupFailure) Unwrap() []error { return []error{e.primary, e.cleanup} }

func Command[C any](owner string, run func(context.Context, C) error) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	file, err := service.ParseConfigFlag(owner, "", os.Args[1:])
	if err == nil {
		var c C
		c, err = service.Load[C](file)
		if err == nil {
			err = run(ctx, c)
		}
	}
	stop()
	if err != nil {
		phase, cause := Failure(err)
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s", owner, phase, cause)
		if failure, ok := errors.AsType[*startupFailure](err); ok {
			_, secondary := Failure(failure.cleanup)
			fmt.Fprint(os.Stderr, " cleanup=", secondary)
		}
		fmt.Fprintln(os.Stderr)
		os.Exit(1)
	}
}

func Failure(err error) (phase, cause string) {
	if failure, ok := errors.AsType[*startupFailure](err); ok {
		return "startup", startupCause(failure.primary)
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
