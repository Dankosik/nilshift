package proc

import (
	"context"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

type StartupError struct{ Primary, Cleanup error }

func (*StartupError) Error() string     { return "startup and cleanup failed" }
func (e *StartupError) Unwrap() []error { return []error{e.Primary, e.Cleanup} }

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

func StartupResult(primary, cleanup error) error {
	if primary == nil {
		return cleanup
	}
	if cleanup == nil {
		return primary
	}
	return &StartupError{Primary: primary, Cleanup: cleanup}
}

func ServerResult(primary, cleanup, serveErr error) error {
	if errors.Is(primary, serveErr) {
		return errors.Join(primary, cleanup)
	}
	return StartupResult(primary, cleanup)
}

func ShutdownCause(err, drainTimeout error) error {
	for _, cause := range []error{drainTimeout, ErrDrain, ErrCleanupTimeout, errCleanupCanceled, ErrCleanup} {
		if errors.Is(err, cause) {
			return cause
		}
	}
	return nil
}

func FormatFailure(err error, classify func(error) (phase, cause string)) string {
	phase, cause := classify(err)
	cleanup := ""
	if failure, ok := errors.AsType[*StartupError](err); ok {
		_, secondary := classify(failure.Cleanup)
		cleanup = " cleanup=" + secondary
	}
	return fmt.Sprintf("phase=%s outcome=failed cause=%s%s", phase, cause, cleanup)
}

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
