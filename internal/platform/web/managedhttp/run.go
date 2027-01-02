// Package managedhttp provides Layer 2 process runners for local HTTP and
// TLS 1.3 HTTPS services with *proc.Scope lifecycle management and optional
// OpenTelemetry export, without PostgreSQL.
package managedhttp

import (
	"context"
	"log/slog"
	"net/http"

	"example.com/backend/internal/platform/internal/httpassembly"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

// Mount registers HTTP handlers on mux and attaches process resources to
// *proc.Scope during startup.
type Mount[C any] func(*http.ServeMux, C, *proc.Scope) error

func (mount Mount[C]) build(c C, server service.Server, options ...web.Option) httpassembly.BuildServer {
	return func(_ context.Context, life *proc.Scope) (*web.Server, error) {
		mux := http.NewServeMux()
		if err := mount(mux, c, life); err != nil {
			return nil, err
		}
		return web.New(server, mux, options...)
	}
}

func run(ctx context.Context, name string, telCfg *telemetry.Config, app httpassembly.Managed, build httpassembly.BuildServer) error {
	var cfg telemetry.Config
	if telCfg != nil {
		cfg = *telCfg
	}
	start, err := telemetry.Prepare(name, cfg)
	if err != nil {
		return err
	}
	return app.Run(ctx, func(startup context.Context, life *proc.Scope) (*web.Server, error) {
		if cfg.Enabled {
			if err := attachTelemetry(startup, life, start); err != nil {
				return nil, err
			}
		}
		return build(startup, life)
	})
}

func attachTelemetry(ctx context.Context, life *proc.Scope, start func(context.Context) (*telemetry.Handle, error)) error {
	tel, err := start(ctx)
	if err != nil {
		return err
	}
	err = life.OnClose(func(cleanup context.Context) error {
		if tel.Shutdown(cleanup, 0) != nil {
			slog.WarnContext(cleanup, "HTTP shutdown", "phase", "telemetry_stopped", "outcome", "failed")
		}
		return nil
	})
	if err != nil {
		_ = tel.Shutdown(context.WithoutCancel(ctx), 0)
		return err
	}
	return nil
}
