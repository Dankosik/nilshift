package service

type listenerError struct{ category, cause error }

func ListenerFailure(category, cause error) error {
	return listenerError{category: category, cause: cause}
}

func (e listenerError) Error() string    { return e.category.Error() }
func (e listenerError) GoString() string { return e.Error() }
func (e listenerError) Unwrap() []error  { return []error{e.category, e.cause} }
