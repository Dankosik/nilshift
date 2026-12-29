package httpassembly

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func Command[C any](name, defaultFile string, run func(context.Context, C) error) {
	service.RunConfigured(name, defaultFile, run, Failure)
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
	if cause, ok := proc.ServerStartupCause(err); ok {
		return cause
	}
	return "unexpected_error"
}
