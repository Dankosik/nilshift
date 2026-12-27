package startup

import (
	"context"
	"errors"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Reason(err error) (string, bool) {
	switch {
	case errors.Is(err, web.ErrServe):
		return web.ErrServe.Error(), true
	case errors.Is(err, context.Canceled):
		return "startup_canceled", true
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout", true
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic, true
	}
	for _, known := range []error{postgres.ErrTarget, web.ErrListen} {
		if errors.Is(err, known) {
			return known.Error(), true
		}
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout", true
	case postgres.Unavailable:
		return "postgres_unavailable", true
	default:
		return "", false
	}
}
