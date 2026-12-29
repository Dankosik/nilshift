package proc

import (
	"context"
	"errors"
	"fmt"
	"io"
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

func ReportFailure(w io.Writer, name string, err error, classify func(error) (phase, cause string)) {
	phase, cause := classify(err)
	cleanup := ""
	if failure, ok := errors.AsType[*StartupError](err); ok {
		_, secondary := classify(failure.Cleanup)
		cleanup = " cleanup=" + secondary
	}
	_, _ = fmt.Fprintf(w, "%s phase=%s outcome=failed cause=%s%s\n", name, phase, cause, cleanup)
}
