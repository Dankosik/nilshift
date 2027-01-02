// Package httpassembly coordinates HTTP server CLI entry points, startup
// assembly, readiness wiring, graceful drain, and dependency cleanup shared
// across Layer 2 HTTP runners.
package httpassembly

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

// Command runs an HTTP executable through service.RunConfigured using
// defaultFile unless overridden via -f, formatting failures with Failure.
func Command[C any](name, defaultFile string, run func(context.Context, C) error) {
	service.RunConfigured(name, defaultFile, run, Failure)
}

// Failure formats an HTTP runner error into a redacted single-line diagnostic
// cause, preserving cleanup failure causes attached to *proc.StartupError.
func Failure(err error) string {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok && failure != nil {
		if failure.Cleanup != nil {
			return Failure(failure.Primary) + " cleanup=" + Failure(failure.Cleanup)
		}
		return Failure(failure.Primary)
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
