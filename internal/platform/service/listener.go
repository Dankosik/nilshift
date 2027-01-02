package service

import "errors"

var (
	// ErrListen categorizes a failure binding or opening a server listener.
	ErrListen = errors.New("listen_failed")
	// ErrServe categorizes an unexpected transport serving error after startup.
	ErrServe = errors.New("serve_failed")
	// ErrTrust categorizes a failure initializing required authentication or TLS
	// trust material.
	ErrTrust = errors.New("trust_unavailable")
)

type listenerError struct{ category, cause error }

// ListenerFailure wraps cause under category so Error and GoString expose only
// category.Error() (redacting low-level socket or path details) while Unwrap
// keeps both category and cause matchable with errors.Is and errors.AsType.
// Returns nil when both category and cause are nil, category directly when
// cause is nil, and defaults a nil category to ErrServe when cause is non-nil.
func ListenerFailure(category, cause error) error {
	if category == nil {
		if cause == nil {
			return nil
		}
		category = ErrServe
	}
	if cause == nil {
		return category
	}
	return listenerError{category: category, cause: cause}
}

func (e listenerError) Error() string    { return e.category.Error() }
func (e listenerError) GoString() string { return e.Error() }
func (e listenerError) Unwrap() []error  { return []error{e.category, e.cause} }
