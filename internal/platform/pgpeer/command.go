package pgpeer

import (
	"context"
	"errors"
	"fmt"
	"os"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func Main(file string, opts Options, check Check, register Register) {
	MainConfig(file, opts.Name, func(ctx context.Context, c Config) error {
		return Run(ctx, c, opts, check, register)
	})
}

func MainConfig[C any](file, name string, run func(context.Context, C) error) {
	service.RunConfigured(name, file, run, func(err error) {
		phase, cause := classify(err)
		secondary := ""
		if failure, ok := errors.AsType[*proc.StartupError](err); ok {
			secondary = " cleanup=" + Reason(failure.Cleanup)
		}
		fmt.Fprintf(os.Stderr, "%s phase=%s outcome=failed cause=%s%s\n", name, phase, cause, secondary)
	})
}

func Reason(err error) string {
	_, cause := classify(err)
	return cause
}

func classify(err error) (phase, cause string) {
	failure, startupFailure := errors.AsType[*proc.StartupError](err)
	if startupFailure {
		err = failure.Primary
	}
	for _, match := range []struct {
		err   error
		phase string
	}{
		{peer.ErrDrainTimeout, "shutdown"},
		{proc.ErrDrain, "shutdown"},
		{proc.ErrCleanupTimeout, "shutdown"},
		{proc.ErrCleanup, "shutdown"},
		{peer.ErrServe, "serve"},
		{peer.ErrListen, "startup"},
		{proc.ErrAssembly, "startup"},
		{postgres.ErrTarget, "startup"},
		{ErrTrust, "startup"},
	} {
		if errors.Is(err, match.err) {
			if startupFailure {
				return "startup", match.err.Error()
			}
			return match.phase, match.err.Error()
		}
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return "startup", diagnostic
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "startup", "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup", "startup_timeout"
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "startup", "postgres_timeout"
	case postgres.Unavailable:
		return "startup", "postgres_unavailable"
	default:
		return "startup", "unexpected_error"
	}
}
