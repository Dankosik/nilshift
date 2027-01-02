package main

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/estimatehttp"
	"example.com/backend/estimates"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
)

func main() {
	pgapi.Command("estimates", "", run)
}

func run(ctx context.Context, c pgapi.LocalConfig) error {
	if err := postgres.DefaultWriteBudget().ValidateTimeout(c.TimeoutMillis); err != nil {
		return err
	}
	opts := pgapi.Options{
		Owner: "estimates", ServiceName: "estimates", Role: pgapi.App,
		StartupTimeout: 5 * time.Second, Postgres: c.Postgres, Telemetry: c.Telemetry,
	}
	return pgapi.Run(ctx, opts, func(startup context.Context, pool *pgxpool.Pool, life *proc.Scope) (*web.Server, error) {
		svc, checks, err := estimates.Attach(life, pool, c.TimeoutMillis)
		if err != nil {
			return nil, err
		}
		if err := checks.Startup(startup); err != nil {
			return nil, err
		}
		routes, err := estimatehttp.Routes(svc, c.MaxBytes)
		if err != nil {
			return nil, err
		}
		return web.New(web.LocalServer(c.LocalConfig), routes, web.WithReady(checks.Ready))
	})
}
