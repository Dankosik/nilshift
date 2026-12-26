package httpapi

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

func Main(name, defaultFile string, mount func(*http.ServeMux, service.LocalConfig)) {
	slog.SetDefault(service.NewLogger(os.Stdout))
	if err := run(name, defaultFile, mount); err != nil {
		fmt.Fprintln(os.Stderr, name, failure(err))
		os.Exit(1)
	}
}

func failure(err error) string {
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

func run(name, defaultFile string, mount func(*http.ServeMux, service.LocalConfig)) error {
	file, err := service.ParseConfigFlag(name, defaultFile, os.Args[1:])
	if err != nil {
		return err
	}
	if mount == nil {
		return configerr.ErrAssembly
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := service.Load[service.LocalConfig](file)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mount(mux, cfg)
	server, err := web.New(cfg.Server(), mux)
	if err != nil {
		return err
	}
	return server.Serve(ctx)
}
