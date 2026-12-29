package ctxerr

import (
	"context"
	"errors"
)

func Canceled(ctx context.Context, err error) bool {
	return ctx.Err() == context.Canceled && Only(ctx, err)
}

func Only(ctx context.Context, err error) bool {
	return ctx.Err() != nil && All(err, func(cause error) bool {
		return errors.Is(cause, ctx.Err()) || errors.Is(cause, context.Cause(ctx))
	})
}

func All(err error, matches func(error) bool) bool {
	if err == nil {
		return false
	}
	if joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); ok {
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
