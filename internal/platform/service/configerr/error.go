package configerr

import (
	"context"
	"errors"
	"strconv"

	"example.com/backend/internal/platform/regfile"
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

type (
	label  string
	Reason string
)

const (
	Required    Reason = "required"
	Invalid     Reason = "invalid"
	OutOfRange  Reason = "out_of_range"
	Unreadable  Reason = "unreadable"
	Conflict    Reason = "conflict"
	Unsupported Reason = "unsupported"
)

type ComponentError struct{ name label }

func New(name label) ComponentError { return ComponentError{name: name} }

func (c ComponentError) Error() string { return string(c.name) + "_config" }
func (ComponentError) Unwrap() error   { return ErrInvalid }

func (c ComponentError) WithReason(reason Reason) error {
	return issue{component: c, reason: reason}
}

func (c ComponentError) Field(name label, reason Reason) error {
	return issue{component: c, field: name, reason: reason}
}

func (c ComponentError) File(name label, cause, invalidContent error) error {
	if cause == nil {
		return nil
	}
	return validationError{cause: cause, category: c.Field(name, FileReason(cause, invalidContent))}
}

func FileReason(err, invalidContent error) Reason {
	switch {
	case errors.Is(err, invalidContent):
		return Invalid
	case errors.Is(err, regfile.ErrNotRegular):
		return "not_regular"
	case errors.Is(err, regfile.ErrTooLarge):
		return "too_large"
	}
	return Unreadable
}

func (c ComponentError) AtLine(reason Reason, line int) error {
	return issue{component: c, reason: reason, line: line}
}

type issue struct {
	component ComponentError
	field     label
	reason    Reason
	line      int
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
