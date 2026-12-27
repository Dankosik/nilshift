package httpassembly

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

func Local[C any](name, defaultFile string, reason func(error) string, run func(context.Context, C, *http.ServeMux) error) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	path, err := service.ParseConfigFlag(name, defaultFile, os.Args[1:])
	if err == nil {
		var cfg C
		cfg, err = service.Load[C](path)
		if err == nil {
			err = run(ctx, cfg, http.NewServeMux())
		}
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, name, reason(err))
		os.Exit(1)
	}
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
