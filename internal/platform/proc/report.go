package proc

import (
	"context"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

// StartupError combines a primary startup failure with a cleanup error
// encountered while unwinding partial startup. Both errors are exposed via
// Unwrap for errors.Is and errors.As matching.
type StartupError struct{ Primary, Cleanup error }

// Error returns a redacted summary message without exposing underlying details.
func (*StartupError) Error() string { return "startup and cleanup failed" }

// Unwrap returns both Primary and Cleanup for error inspection.
func (e *StartupError) Unwrap() []error { return []error{e.Primary, e.Cleanup} }

// CheckStartup reconciles a startup error with ctx.Err(), preserving err if it
// already matches the context error or joining both otherwise.
func CheckStartup(ctx context.Context, err error) error {
	cause := ctx.Err()
	if err == nil {
		return cause
	}
	if cause == nil || errors.Is(err, cause) {
		return err
	}
	return errors.Join(err, cause)
}

// StartupResult returns a *StartupError when both primary and cleanup are
// non-nil, or whichever single error is non-nil.
func StartupResult(primary, cleanup error) error {
	if primary == nil {
		return cleanup
	}
	if cleanup == nil {
		return primary
	}
	return &StartupError{Primary: primary, Cleanup: cleanup}
}

// ServerResult joins primary and cleanup when primary matches serveErr, and
// delegates to StartupResult otherwise so startup unwind failures stay distinct
// from serving errors.
func ServerResult(primary, cleanup, serveErr error) error {
	if errors.Is(primary, serveErr) {
		return errors.Join(primary, cleanup)
	}
	return StartupResult(primary, cleanup)
}

// ShutdownCause returns the highest-precedence shutdown error matching err
// among drainTimeout, ErrDrain, ErrCleanupTimeout, cleanup cancellation, and
// ErrCleanup, or nil if none match.
func ShutdownCause(err, drainTimeout error) error {
	for _, cause := range []error{drainTimeout, ErrDrain, ErrCleanupTimeout, errCleanupCanceled, ErrCleanup} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	return nil
}

// FormatFailure renders a redacted key-value failure summary using classify,
// appending cleanup=<cause> when err wraps a *StartupError.
func FormatFailure(err error, classify func(error) (phase, cause string)) string {
	phase, cause := classify(err)
	cleanup := ""
	if failure, ok := errors.AsType[*StartupError](err); ok {
		_, secondary := classify(failure.Cleanup)
		cleanup = " cleanup=" + secondary
	}
	return fmt.Sprintf("phase=%s outcome=failed cause=%s%s", phase, cause, cleanup)
}

// ServerStartupCause maps common server startup errors (configuration
// diagnostics, listener/trust errors, assembly/registration errors, and
// startup cancellation or timeout) to stable diagnostic cause tokens.
func ServerStartupCause(err error) (string, bool) {
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic, true
	}
	for _, cause := range []error{service.ErrListen, service.ErrTrust, ErrAssembly, ErrRegistration} {
		if errors.Is(err, cause) {
			return cause.Error(), true
		}
	}
	if errors.Is(err, context.Canceled) {
		return "startup_canceled", true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "startup_timeout", true
	}
	return "", false
}
