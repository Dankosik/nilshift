package workerhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/worker"
)

func Local[C any](config func(C) *service.LocalConfig) func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error {
	return func(ctx context.Context, c C, run func(context.Context, worker.BeforeIntake) error) error {
		if config == nil {
			return worker.ErrConfig
		}
		return RunLocal(ctx, config(c), run)
	}
}

func RunLocal(ctx context.Context, cfg *service.LocalConfig, run func(context.Context, worker.BeforeIntake) error) error {
	if run == nil {
		return worker.ErrConfig
	}
	if cfg == nil {
		return run(ctx, nil)
	}
	if cfg.Validate() != nil {
		return worker.ErrConfig
	}
	life, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var done <-chan error
	err := run(life, func(startup context.Context, ready func(context.Context) bool) error {
		if ready == nil || done != nil {
			return worker.ErrConfig
		}
		server, err := web.New(web.LocalServer(*cfg), http.NotFoundHandler(), web.WithReady(ready))
		if err != nil {
			return worker.ErrConfig
		}
		_, done, err = server.Start(life, startup, stop)
		return err
	})
	stop(nil)
	if done != nil {
		err = errors.Join(err, <-done)
	}
	if errors.Is(err, web.ErrListen) {
		slog.ErrorContext(ctx, "worker diagnostics", "reason", web.ErrListen.Error())
	} else if errors.Is(err, web.ErrServe) {
		slog.ErrorContext(ctx, "worker diagnostics", "reason", web.ErrServe.Error())
	}
	return err
}
