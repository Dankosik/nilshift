package configerr

import "errors"

type Provider string

func (p Provider) Error() string { return string(p) + "_config" }

func (p Provider) Field(name string) error {
	return fieldError{provider: p, name: name}
}

type fieldError struct {
	provider Provider
	name     string
}

func (e fieldError) Error() string { return "field " + e.name + ": " + e.provider.Error() }

func (e fieldError) Unwrap() error { return e.provider }

func ProviderField(err error) (provider, field string, ok bool) {
	e, ok := errors.AsType[fieldError](err)
	return string(e.provider), e.name, ok
}
