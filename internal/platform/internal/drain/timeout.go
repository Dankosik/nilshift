package drain

import "errors"

var ErrDrain = errors.New("resource_drain_failed")

type timeoutError struct{ label string }

func Timeout(label string) error { return &timeoutError{label: label} }

func (e *timeoutError) Error() string { return e.label }
func (*timeoutError) Unwrap() error   { return ErrDrain }
