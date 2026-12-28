package httpassembly

import (
	"context"
	"errors"
	"fmt"
	"os"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Command[C any](name, defaultFile string, run func(context.Context, C) error) {
	service.RunConfigured(name, defaultFile, run, func(err error) {
		fmt.Fprintln(os.Stderr, name, Failure(err))
	})
}

func Failure(err error) string {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return Failure(failure.Primary) + " cleanup=" + Failure(failure.Cleanup)
	}
	if shutdown := proc.ShutdownCause(err, web.ErrDrainTimeout); shutdown != nil {
		return shutdown.Error()
	}
	if errors.Is(err, web.ErrServe) {
		return web.ErrServe.Error()
	}
	if cause, ok := StartupCause(err); ok {
		return cause
	}
	return "unexpected_error"
}

func StartupCause(err error) (string, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return "startup_canceled", true
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout", true
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic, true
	}
	for _, cause := range []error{web.ErrListen, web.ErrTrust, proc.ErrAssembly, proc.ErrRegistration} {
		if errors.Is(err, cause) {
			return cause.Error(), true
		}
	}
	return "", false
}
