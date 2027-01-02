package proc

import (
	"context"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/service"
)

// StartupError combines a primary startup failure with a cleanup error
// encountered while unwinding partial startup. Both errors are exposed via
// Unwrap for errors.Is and errors.AsType matching, while Error and GoString
// stay redacted.
type StartupError struct{ Primary, Cleanup error }

// Error returns a redacted summary message without exposing underlying details.
func (*StartupError) Error() string { return "startup and cleanup failed" }

// GoString returns the same redacted summary as Error so %#v formatting cannot
// leak private error fields.
func (e *StartupError) GoString() string { return e.Error() }

// Unwrap returns both Primary and Cleanup for error inspection.
func (e *StartupError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return []error{e.Primary, e.Cleanup}
}

// CheckStartup reconciles a startup error with ctx.Err(), preserving err if it
// already matches the context error or joining both otherwise. A nil ctx fails
// closed with [ErrAssembly].
func CheckStartup(ctx context.Context, err error) error {
	cause := ErrAssembly
	if ctx != nil {
		cause = ctx.Err()
	}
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
	if serveErr != nil && errors.Is(primary, serveErr) {
		if cleanup == nil {
			return primary
		}
		return errors.Join(primary, cleanup)
	}
	return StartupResult(primary, cleanup)
}

// ShutdownCause returns the highest-precedence shutdown error matching err
// among drainTimeout, ErrDrain, ErrCleanupTimeout, cleanup cancellation, and
// ErrCleanup, or nil if none match.
func ShutdownCause(err, drainTimeout error) error {
	if err == nil {
		return nil
	}
	for _, cause := range []error{drainTimeout, ErrDrain, ErrCleanupTimeout, errCleanupCanceled, ErrCleanup} {
		if cause != nil && errors.Is(err, cause) {
			return cause
		}
	}
	return nil
}

// FormatFailure renders a redacted key-value failure summary using classify,
// appending cleanup=<cause> when err wraps a *StartupError with a non-nil
// Cleanup error. A nil classify fails closed with [ErrAssembly].
func FormatFailure(err error, classify func(error) (phase, cause string)) string {
	if classify == nil {
		return fmt.Sprintf("phase=startup outcome=failed cause=%s", ErrAssembly)
	}
	phase, cause := classify(err)
	if failure, ok := errors.AsType[*StartupError](err); ok && failure != nil && failure.Cleanup != nil {
		_, cleanup := classify(failure.Cleanup)
		return fmt.Sprintf("phase=%s outcome=failed cause=%s cleanup=%s", phase, cause, cleanup)
	}
	return fmt.Sprintf("phase=%s outcome=failed cause=%s", phase, cause)
}

// ServerStartupCause maps common server startup errors via
// [service.StartupFailureCause], layering [ErrAssembly] and [ErrRegistration]
// ahead of [service.StartupContextCause].
func ServerStartupCause(err error) (string, bool) {
	if cause, ok := service.StartupFailureCause(err); ok {
		return cause, true
	}
	for _, procCause := range []error{ErrAssembly, ErrRegistration} {
		if errors.Is(err, procCause) {
			return procCause.Error(), true
		}
	}
	return service.StartupContextCause(err)
}
