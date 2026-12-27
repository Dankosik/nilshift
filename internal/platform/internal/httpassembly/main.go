package httpassembly

import (
	"context"
	"errors"
	"fmt"
	"os"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Local[C any](name, defaultFile string, reason func(error) string, run func(context.Context, C) error) {
	service.RunConfigured(name, defaultFile, run, func(err error) {
		fmt.Fprintln(os.Stderr, name, reason(err))
	})
}

func Failure(err error) string {
	for _, cause := range []error{web.ErrDrainTimeout, web.ErrServe, web.ErrListen} {
		if errors.Is(err, cause) {
			return cause.Error()
		}
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	return "unexpected_error"
}
