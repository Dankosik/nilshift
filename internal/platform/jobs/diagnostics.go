package jobs

import (
	"errors"

	"example.com/backend/internal/platform/worker"
)

// StartupDiagnostic holds a redacted operator diagnostic message and optional
// lifecycle sentinel error returned by [KnownStartupReason].
type StartupDiagnostic = worker.StartupDiagnostic

var startupReasons = worker.StartupReasons{
	AccessError:  ErrAccess,
	StartupError: ErrStartup,
	Fallback:     ErrStartup.Error(),
	Domain: func(err error) (string, bool) {
		if problem, ok := errors.AsType[registryError](err); ok {
			return problem.Error(), true
		}
		switch {
		case errors.Is(err, ErrRegistry):
			return ErrRegistry.Error(), true
		case errors.Is(err, ErrUnknownKind):
			return "job_kind_unregistered, restore a worker with compatible job decoders and queue bindings before retrying", true
		default:
			return "", false
		}
	},
}

// StartupReason returns a concise, redacted diagnostic string for a worker
// startup or shutdown error, defaulting to [ErrStartup].Error().
func StartupReason(err error) string {
	return startupReasons.Reason(err)
}

// KnownStartupReason classifies known process, configuration, registry,
// retained-kind ([ErrUnknownKind]), privilege ([ErrAccess]), and timeout
// errors into a [StartupDiagnostic].
func KnownStartupReason(err error) (StartupDiagnostic, bool) {
	return startupReasons.Known(err)
}
