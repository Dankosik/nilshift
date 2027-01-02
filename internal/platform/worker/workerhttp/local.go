// Package workerhttp runs an optional loopback-only HTTP probe server alongside
// a background worker.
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

// Local adapts a configuration selector into a diagnostics wrapper suitable
// for jobs.Command.RunWithDiagnostics, delegating to [RunLocal].
func Local[C any](config func(C) *service.LocalConfig) func(context.Context, C, func(context.Context, worker.BeforeIntake) error) error {
	return func(ctx context.Context, c C, run func(context.Context, worker.BeforeIntake) error) error {
		if config == nil {
			return configerr.ErrAssembly
		}
		return RunLocal(ctx, config(c), run)
	}
}

// RunLocal runs a worker with an optional loopback-only HTTP liveness and
// readiness server (all other paths return 404). When cfg is nil, run is
// called directly with a nil [worker.BeforeIntake]. Otherwise RunLocal passes
// a single-use [worker.BeforeIntake] hook that starts the probe server before
// intake begins; if the probe server fails it cancels run's context, and on
// exit RunLocal drains the probe server and joins any server error.
func RunLocal(ctx context.Context, cfg *service.LocalConfig, run func(context.Context, worker.BeforeIntake) error) (runErr error) {
	if run == nil {
		return configerr.ErrAssembly
	}
	if cfg == nil {
		return run(ctx, nil)
	}
	local := *cfg
	if err := local.Validate(); err != nil {
		return worker.ConfigError(err)
	}
	serverConfig := web.LocalServer(local)
	life, stop := context.WithCancelCause(ctx)
	var bound bool
	var done <-chan error
	defer func() {
		stop(nil)
		if done != nil {
			runErr = errors.Join(runErr, <-done)
		}
	}()

	bind := func(startup context.Context, ready func(context.Context) bool) error {
		if ready == nil || bound {
			return configerr.ErrAssembly
		}
		bound = true
		server, err := web.New(serverConfig, http.NotFoundHandler(), web.WithReady(ready))
		if err != nil {
			return worker.ConfigError(err)
		}
		_, done, err = server.Start(life, startup, stop)
		return err
	}
	return run(life, bind)
}
