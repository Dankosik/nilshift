package jobs

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/worker"
)

// StartupDiagnostic holds a redacted operator diagnostic message and optional
// lifecycle sentinel error returned by [KnownStartupReason].
type StartupDiagnostic struct {
	Text           string
	LifecycleError error
}

// StartupReason returns a concise, redacted diagnostic string for a worker
// startup or shutdown error, defaulting to [ErrStartup].Error().
func StartupReason(err error) string {
	if diagnostic, ok := KnownStartupReason(err); ok {
		return diagnostic.Text
	}
	return ErrStartup.Error()
}

// KnownStartupReason classifies known process, configuration, registry,
// retained-kind ([ErrUnknownKind]), privilege ([ErrAccess]), and timeout
// errors into a [StartupDiagnostic].
func KnownStartupReason(err error) (StartupDiagnostic, bool) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return KnownStartupReason(failure.Primary)
	}
	if shutdown := proc.ShutdownCause(err, ErrDrainTimeout); shutdown != nil {
		return StartupDiagnostic{Text: shutdown.Error(), LifecycleError: shutdown}, true
	}
	for _, lifecycleErr := range []error{proc.ErrAssembly, proc.ErrRegistration} {
		if errors.Is(err, lifecycleErr) {
			return StartupDiagnostic{Text: lifecycleErr.Error(), LifecycleError: lifecycleErr}, true
		}
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return StartupDiagnostic{Text: diagnostic}, true
	}
	if problem, ok := errors.AsType[registryError](err); ok {
		return StartupDiagnostic{Text: problem.Error()}, true
	}
	switch {
	case errors.Is(err, service.ErrListen):
		return StartupDiagnostic{Text: service.ErrListen.Error()}, true
	case errors.Is(err, service.ErrServe):
		return StartupDiagnostic{Text: service.ErrServe.Error()}, true
	case errors.Is(err, ErrRegistry):
		return StartupDiagnostic{Text: ErrRegistry.Error()}, true
	case errors.Is(err, ErrUnknownKind):
		return StartupDiagnostic{Text: "job_kind_unregistered, restore a worker with compatible job decoders and queue bindings before retrying"}, true
	case errors.Is(err, ErrAccess), postgres.IsRequiredAccessFailure(err):
		return StartupDiagnostic{Text: ErrAccess.Error()}, true
	case errors.Is(err, context.Canceled):
		return StartupDiagnostic{Text: "startup_canceled"}, true
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, worker.ErrStartupTimeout):
		return StartupDiagnostic{Text: "startup_timeout"}, true
	case errors.Is(err, ErrStartup), errors.Is(err, worker.ErrStartup):
		return StartupDiagnostic{Text: ErrStartup.Error()}, true
	default:
		return StartupDiagnostic{}, false
	}
}
