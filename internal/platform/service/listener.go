package service

import "errors"

var (
	ErrListen = errors.New("listen_failed")
	ErrServe  = errors.New("serve_failed")
	ErrTrust  = errors.New("trust_unavailable")
)

type listenerError struct{ category, cause error }

func ListenerFailure(category, cause error) error {
	return listenerError{category: category, cause: cause}
}

func (e listenerError) Error() string    { return e.category.Error() }
func (e listenerError) GoString() string { return e.Error() }
func (e listenerError) Unwrap() []error  { return []error{e.category, e.cause} }
