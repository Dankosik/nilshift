package pgpeer

import (
	"context"
	"errors"
	"os"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func Main(file string, opts Options, readinessCheck Check, register Register) {
	MainConfig(file, opts.Name, func(ctx context.Context, c Config) error {
		return Run(ctx, c, opts, readinessCheck, register)
	})
}

func MainConfig[C any](file, name string, run func(context.Context, C) error) {
	service.RunConfigured(name, file, run, func(err error) {
		proc.ReportFailure(os.Stderr, name, err, Failure)
	})
}

func Failure(err error) (phase, cause string) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		_, cause := classifyPrimary(failure.Primary)
		return "startup", cause
	}
	return classifyPrimary(err)
}

func classifyPrimary(err error) (phase, cause string) {
	if shutdown := proc.ShutdownCause(err, peer.ErrDrainTimeout); shutdown != nil {
		return "shutdown", shutdown.Error()
	}
	if errors.Is(err, peer.ErrServe) {
		return "serve", peer.ErrServe.Error()
	}
	for _, known := range []error{peer.ErrListen, proc.ErrAssembly, postgres.ErrTarget, ErrTrust} {
		if errors.Is(err, known) {
			return "startup", known.Error()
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
