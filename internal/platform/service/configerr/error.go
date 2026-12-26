package configerr

import (
	"errors"
	"strconv"
)

var (
	ErrInvalid  = errors.New("configuration_invalid")
	ErrAssembly = errors.New("assembly_invalid")
)

type validationError struct{ cause error }

func Validation(err error) error {
	if err == nil {
		return nil
	}
	return validationError{cause: err}
}

func (e validationError) Error() string {
	d, _ := Details(e)
	return d.String()
}

func (e validationError) Unwrap() []error { return []error{e.cause, ErrInvalid} }

type label string

const (
	Required    label = "required"
	Invalid     label = "invalid"
	OutOfRange  label = "out_of_range"
	Unreadable  label = "unreadable"
	Conflict    label = "conflict"
	Unsupported label = "unsupported"
)

type Component struct{ name label }

func New(name label) Component { return Component{name: name} }

func (c Component) Error() string { return string(c.name) + "_config" }
func (c Component) Unwrap() error { return ErrInvalid }

func (c Component) Field(name, reason label) error {
	return issue{component: c, field: name, reason: reason}
}

func (c Component) File(name label, err, invalidContent error) error {
	if errors.Is(err, invalidContent) {
		return c.Field(name, Invalid)
	}
	return c.Field(name, Unreadable)
}

func (c Component) AtLine(reason label, line int) error {
	return issue{component: c, reason: reason, line: line}
}

type issue struct {
	component     Component
	field, reason label
	line          int
}

func (e issue) Unwrap() error { return e.component }
func (e issue) Error() string { return e.detail().String() }

func (e issue) detail() Detail {
	return Detail{Component: string(e.component.name), Field: string(e.field), Reason: string(e.reason), Line: e.line}
}

type Detail struct {
	Component, Field, Reason string
	Line                     int
}

func Details(err error) (Detail, bool) {
	if e, ok := errors.AsType[issue](err); ok {
		return e.detail(), true
	}
	if c, ok := errors.AsType[Component](err); ok {
		return Detail{Component: string(c.name)}, true
	}
	return Detail{}, errors.Is(err, ErrInvalid)
}

func Diagnostic(err error) (string, bool) {
	if errors.Is(err, ErrAssembly) {
		return ErrAssembly.Error(), true
	}
	d, ok := Details(err)
	if !ok {
		return "", false
	}
	return d.String(), true
}

func (d Detail) String() string {
	s := ErrInvalid.Error()
	if d.Component != "" {
		s += " component=" + d.Component
	}
	if d.Field != "" {
		s += " field=" + d.Field
	}
	if d.Reason != "" {
		s += " reason=" + d.Reason
	}
	if d.Line > 0 {
		s += " line=" + strconv.Itoa(d.Line)
	}
	return s
}
