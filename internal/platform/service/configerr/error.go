package configerr

import (
	"context"
	"errors"
	"strconv"
)

var (
	ErrInvalid  = errors.New("configuration_invalid")
	ErrAssembly = errors.New("assembly_invalid")
)

type validationError struct{ cause, category error }

func Validation(err error) error {
	if err == nil {
		return nil
	}
	for _, category := range []error{ErrAssembly, context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, category) {
			return validationError{cause: err, category: category}
		}
	}
	return validationError{cause: err, category: ErrInvalid}
}

func (e validationError) Error() string {
	if !errors.Is(e.category, ErrInvalid) {
		return e.category.Error()
	}
	d, _ := Details(e)
	return d.String()
}

func (e validationError) GoString() string { return e.Error() }
func (e validationError) Unwrap() []error  { return []error{e.cause, e.category} }

type label string

const (
	Required    label = "required"
	Invalid     label = "invalid"
	OutOfRange  label = "out_of_range"
	Unreadable  label = "unreadable"
	Conflict    label = "conflict"
	Unsupported label = "unsupported"
)

type ComponentError struct{ name label }

func New(name label) ComponentError { return ComponentError{name: name} }

func (c ComponentError) Error() string { return string(c.name) + "_config" }
func (ComponentError) Unwrap() error   { return ErrInvalid }

func (c ComponentError) WithReason(reason label) error {
	return issue{component: c, reason: reason}
}

func (c ComponentError) Field(name, reason label) error {
	return issue{component: c, field: name, reason: reason}
}

func FileReason(err, invalidContent error) label {
	if errors.Is(err, invalidContent) {
		return Invalid
	}
	return Unreadable
}

func (c ComponentError) AtLine(reason label, line int) error {
	return issue{component: c, reason: reason, line: line}
}

type issue struct {
	component     ComponentError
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
	if c, ok := errors.AsType[ComponentError](err); ok {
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
