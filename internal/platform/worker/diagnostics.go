package worker

import (
	"errors"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
)

const (
	startupCanceledReason = "startup_canceled"
	startupTimeoutReason  = "startup_timeout"
)

var lifecycleErrors = [...]error{proc.ErrAssembly, proc.ErrRegistration}

// StartupDiagnostic holds a redacted operator diagnostic message and optional
// lifecycle sentinel error returned by [KnownStartupReason] or
// [StartupReasons.Known].
type StartupDiagnostic struct {
	Text           string
	LifecycleError error
}

// StartupReasons classifies managed worker startup and shutdown errors into
// redacted diagnostics by layering lifecycle, configuration, transport,
// domain-specific, access, cancellation, timeout, runtime, and fallback rules
// in one consistent precedence order.
type StartupReasons struct {
	// DrainTimeout overrides the diagnostic text for [ErrDrainTimeout] when non-empty.
	DrainTimeout string
	// AccessError is matched alongside [postgres.IsRequiredAccessFailure] and
	// supplies their diagnostic text when non-nil.
	AccessError error
	// StartupError is an optional domain startup sentinel treated like [ErrStartup].
	StartupError error
	// Fallback is the diagnostic text returned for [ErrStartup], StartupError,
	// and unrecognized errors; defaults to StartupError or [ErrStartup].Error().
	Fallback string
	// Domain classifies worker-specific startup errors before access,
	// cancellation, and timeout fallbacks.
	Domain func(error) (string, bool)
	// Runtime classifies worker-specific post-startup errors when no lifecycle,
	// config, transport, domain, access, cancellation, or startup error matched.
	Runtime func(error) (string, bool)
}

// KnownStartupReason classifies generic worker lifecycle, configuration,
// transport, cancellation, timeout, and startup errors into a
// [StartupDiagnostic].
func KnownStartupReason(err error) (StartupDiagnostic, bool) {
	return (StartupReasons{}).Known(err)
}

// Known classifies err using r's layered startup and shutdown precedence rules.
func (r StartupReasons) Known(err error) (StartupDiagnostic, bool) {
	if failure, ok := errors.AsType[*proc.StartupError](err); ok {
		return r.Known(failure.Primary)
	}
	if shutdown := proc.ShutdownCause(err, ErrDrainTimeout); shutdown != nil {
		text := shutdown.Error()
		if errors.Is(shutdown, ErrDrainTimeout) && r.DrainTimeout != "" {
			text = r.DrainTimeout
		}
		return StartupDiagnostic{Text: text, LifecycleError: shutdown}, true
	}
	for _, lifecycleErr := range lifecycleErrors {
		if errors.Is(err, lifecycleErr) {
			return StartupDiagnostic{Text: lifecycleErr.Error(), LifecycleError: lifecycleErr}, true
		}
	}
	serviceCause, hasServiceCause := service.StartupCause(err)
	if hasServiceCause && serviceCause != startupCanceledReason && serviceCause != startupTimeoutReason {
		return StartupDiagnostic{Text: serviceCause}, true
	}
	if errors.Is(err, service.ErrServe) {
		return StartupDiagnostic{Text: service.ErrServe.Error()}, true
	}
	if r.Domain != nil {
		if text, ok := r.Domain(err); ok {
			return StartupDiagnostic{Text: text}, true
		}
	}
	if r.AccessError != nil && (errors.Is(err, r.AccessError) || postgres.IsRequiredAccessFailure(err)) {
		return StartupDiagnostic{Text: r.AccessError.Error()}, true
	}
	if hasServiceCause {
		return StartupDiagnostic{Text: serviceCause}, true
	}
	if errors.Is(err, ErrStartupTimeout) {
		return StartupDiagnostic{Text: startupTimeoutReason}, true
	}
	if errors.Is(err, ErrStartup) || (r.StartupError != nil && errors.Is(err, r.StartupError)) {
		return StartupDiagnostic{Text: r.fallback()}, true
	}
	if r.Runtime != nil {
		if text, ok := r.Runtime(err); ok {
			return StartupDiagnostic{Text: text}, true
		}
	}
	return StartupDiagnostic{}, false
}

// Reason returns a redacted diagnostic string for err, falling back to
// r.Fallback (or r.StartupError / [ErrStartup].Error() when empty).
func (r StartupReasons) Reason(err error) string {
	if diagnostic, ok := r.Known(err); ok {
		return diagnostic.Text
	}
	return r.fallback()
}

func (r StartupReasons) fallback() string {
	if r.Fallback != "" {
		return r.Fallback
	}
	if r.StartupError != nil {
		return r.StartupError.Error()
	}
	return ErrStartup.Error()
}
