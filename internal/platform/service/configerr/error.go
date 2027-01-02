// Package configerr provides Layer 1 redacted, structured configuration and
// assembly validation errors.
//
// Formatted errors emit only developer-defined component, field, reason, and
// line tokens rather than raw configuration values or file paths, while
// preserving the underlying cause and category sentinels for errors.Is and
// errors.AsType matching. Constructors accept an unexported string type so
// callers can pass compile-time string constants but cannot pass dynamic
// runtime strings as component or field names.
package configerr

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"example.com/backend/internal/platform/service/regfile"
)

var (
	// ErrInvalid is the sentinel category for invalid operator configuration.
	ErrInvalid = errors.New("configuration_invalid")
	// ErrAssembly is the sentinel category for programmer/wiring assembly errors.
	ErrAssembly = errors.New("assembly_invalid")
)

type validationError struct{ cause, category error }

// Validation classifies err under ErrAssembly, context.Canceled,
// context.DeadlineExceeded, or ErrInvalid (in that precedence order) so Error
// and GoString stay redacted while Unwrap preserves both cause and category.
// Returns nil when err is nil.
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
func (e validationError) Unwrap() []error  { return []error{e.category, e.cause} }

type (
	label string
	// Reason is a stable redacted failure reason token for configuration diagnostics.
	Reason string
)

const (
	// Required indicates a mandatory field or flag was omitted or blank.
	Required Reason = "required"
	// Invalid indicates a value failed format, syntax, or semantic validation.
	Invalid Reason = "invalid"
	// OutOfRange indicates a numeric or duration value fell outside allowed bounds.
	OutOfRange Reason = "out_of_range"
	// Unreadable indicates a referenced file could not be opened or read.
	Unreadable Reason = "unreadable"
	// NotRegular indicates a referenced file was not a regular file (for example, a directory, FIFO, or device).
	NotRegular Reason = "not_regular"
	// TooLarge indicates a referenced file exceeded its configured byte limit.
	TooLarge Reason = "too_large"
	// Conflict indicates two settings or repeated flags contradict each other.
	Conflict Reason = "conflict"
	// Unsupported indicates an unrecognized format, mode, or file extension.
	Unsupported Reason = "unsupported"
)

// ComponentError builds redacted configuration errors scoped to a single
// component name. Every error it produces unwraps to ErrInvalid. Component and
// field name parameters use an unexported string type so only compile-time
// string constants are accepted.
type ComponentError struct{ name label }

// New creates a ComponentError for the named configuration component.
func New(name label) ComponentError { return ComponentError{name: name} }

// Error returns the component-scoped error label ("<name>_config").
func (c ComponentError) Error() string { return string(c.name) + "_config" }

// Unwrap returns ErrInvalid so errors.Is(err, ErrInvalid) matches all
// ComponentError values.
func (ComponentError) Unwrap() error { return ErrInvalid }

// WithReason returns a redacted configuration error for c with reason.
func (c ComponentError) WithReason(reason Reason) error {
	return issue{component: c, reason: reason}
}

// Field returns a redacted configuration error for the named field on c.
func (c ComponentError) Field(name label, reason Reason) error {
	return issue{component: c, field: name, reason: reason}
}

// File classifies a file read or content-parse failure for field name on c
// using FileReason, preserving cause via Unwrap while keeping Error redacted.
// Returns nil when cause is nil.
func (c ComponentError) File(name label, cause, invalidContent error) error {
	if cause == nil {
		return nil
	}
	return validationError{cause: cause, category: c.Field(name, FileReason(cause, invalidContent))}
}

// FileReason maps a file I/O or parsing error to a stable Reason: Invalid when
// invalidContent is non-nil and err matches it, NotRegular for
// regfile.ErrNotRegular, TooLarge for regfile.ErrTooLarge, or Unreadable
// otherwise.
func FileReason(err, invalidContent error) Reason {
	switch {
	case invalidContent != nil && errors.Is(err, invalidContent):
		return Invalid
	case errors.Is(err, regfile.ErrNotRegular):
		return NotRegular
	case errors.Is(err, regfile.ErrTooLarge):
		return TooLarge
	}
	return Unreadable
}

// AtLine returns a redacted configuration error for c annotated with a 1-based
// source line number.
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

// Detail holds the redacted structured fields extracted from a configuration
// validation error.
type Detail struct {
	Component, Field, Reason string
	Line                     int
}

// Details extracts structured diagnostic metadata from err. It returns ok=true
// when err wraps a ComponentError issue, a ComponentError, or ErrInvalid.
func Details(err error) (Detail, bool) {
	if e, ok := errors.AsType[issue](err); ok {
		return e.detail(), true
	}
	if c, ok := errors.AsType[ComponentError](err); ok {
		return Detail{Component: string(c.name)}, true
	}
	return Detail{}, errors.Is(err, ErrInvalid)
}

// Diagnostic formats err as a stable redacted diagnostic string when it
// matches ErrAssembly or ErrInvalid, returning ok=false for unrelated errors.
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

// String renders d as "configuration_invalid" followed by any populated
// component=, field=, reason=, and line= tokens.
func (d Detail) String() string {
	var b strings.Builder
	b.WriteString(ErrInvalid.Error())
	if d.Component != "" {
		b.WriteString(" component=")
		b.WriteString(d.Component)
	}
	if d.Field != "" {
		b.WriteString(" field=")
		b.WriteString(d.Field)
	}
	if d.Reason != "" {
		b.WriteString(" reason=")
		b.WriteString(d.Reason)
	}
	if d.Line > 0 {
		b.WriteString(" line=")
		b.WriteString(strconv.Itoa(d.Line))
	}
	return b.String()
}
