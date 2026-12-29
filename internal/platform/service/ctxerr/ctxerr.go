package ctxerr

import (
	"context"
	"errors"
)

func Canceled(ctx context.Context, err error) bool {
	return ctx.Err() == context.Canceled && Only(ctx, err)
}

func Only(ctx context.Context, err error) bool {
	if ctx.Err() == nil || err == nil {
		return false
	}
	if joined, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !Only(ctx, cause) {
				return false
			}
		}
		return len(causes) != 0
	}
	return errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx))
}
