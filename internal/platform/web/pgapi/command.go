package pgapi

import (
	"context"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

// Command runs a PostgreSQL-backed HTTP binary via service.RunConfigured
// using defaultFile unless overridden via -f <config.yaml>, formatting failures
// with proc.FormatFailure and Failure. When defaultFile is empty, -f is
// required.
func Command[C any](owner, defaultFile string, run func(context.Context, C) error) {
	service.RunConfigured(owner, defaultFile, run, func(err error) string {
		return proc.FormatFailure(err, Failure)
	})
}

// Failure classifies pgapi startup, serving, HTTP drain timeout
// (web.ErrDrainTimeout), and cleanup errors into stable (phase, cause) tokens
// for proc.FormatFailure.
func Failure(err error) (phase, cause string) {
	return pgrun.Failure(err, web.ErrDrainTimeout)
}
