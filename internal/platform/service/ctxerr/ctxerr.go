// Package ctxerr provides Layer 1 predicates for distinguishing pure context
// cancellation or expiration from mixed or application errors across joined
// error trees.
package ctxerr

import (
	"context"
	"errors"
)

type multiError interface {
	error
	Unwrap() []error
}

// Canceled reports whether ctx was canceled (ctx.Err() == context.Canceled)
// and every leaf error in err is attributable solely to ctx.
func Canceled(ctx context.Context, err error) bool {
	return ctx != nil && ctx.Err() == context.Canceled && Only(ctx, err)
}

// Only reports whether ctx is done and every leaf error in err matches either
// ctx.Err() or context.Cause(ctx).
func Only(ctx context.Context, err error) bool {
	if ctx == nil {
		return false
	}
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return false
	}
	ctxCause := context.Cause(ctx)
	return All(err, func(cause error) bool {
		return errors.Is(cause, ctxErr) || errors.Is(cause, ctxCause)
	})
}

// All recursively traverses err through multi-error Unwrap() []error chains
// and reports whether err is non-nil, contains at least one leaf error, and
// every leaf satisfies matches.
func All(err error, matches func(error) bool) bool {
	if err == nil || matches == nil {
		return false
	}
	if joined, ok := errors.AsType[multiError](err); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !All(cause, matches) {
				return false
			}
		}
		return len(causes) != 0
	}
	return matches(err)
}
