package workerhttp

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/worker"
)

func Local[C any](config func(C) *service.LocalConfig) func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error {
	return func(ctx context.Context, c C, run func(context.Context, worker.BeforeIntake) error) error {
		if config == nil {
			return configerr.ErrAssembly
		}
		return RunLocal(ctx, config(c), run)
	}
}

func RunLocal(ctx context.Context, cfg *service.LocalConfig, run func(context.Context, worker.BeforeIntake) error) error {
	if run == nil {
		return configerr.ErrAssembly
	}
	if cfg == nil {
		return run(ctx, nil)
	}
	if err := cfg.Validate(); err != nil {
		return worker.ConfigError(err)
	}
	life, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var done <-chan error
	err := run(life, func(startup context.Context, ready func(context.Context) bool) error {
		if ready == nil || done != nil {
			return configerr.ErrAssembly
		}
		server, err := web.New(web.LocalServer(*cfg), http.NotFoundHandler(), web.WithReady(ready))
		if err != nil {
			return worker.ConfigError(err)
		}
		_, done, err = server.Start(life, startup, stop)
		return err
	})
	stop(nil)
	if done != nil {
		err = errors.Join(err, <-done)
	}
	return err
}
