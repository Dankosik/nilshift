package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
)

type WorkerConfig struct {
	Postgres   postgres.Config   `yaml:"Postgres"`
	MaxWorkers int               `yaml:"MaxWorkers"`
	Telemetry  *telemetry.Config `yaml:"Telemetry"`
}

func (c WorkerConfig) Validate() error {
	_, err := ResolveMaxWorkers(c.MaxWorkers)
	return err
}

func WorkerCommand(configFile string, open func(context.Context, *proc.Scope) (Gateway, error), assemble func(context.Context, *pgxpool.Pool, int, Gateway) (*jobs.Registry, error)) jobs.Command[WorkerConfig] {
	if assemble == nil || open == nil {
		return jobs.Command[WorkerConfig]{}
	}
	return jobs.Command[WorkerConfig]{
		Owner: paymentstate.Owner, ConfigFile: configFile,
		Postgres:  func(c *WorkerConfig) postgres.Config { return c.Postgres },
		Telemetry: func(c *WorkerConfig) *telemetry.Config { return c.Telemetry },
		Assemble: func(ctx context.Context, pool *pgxpool.Pool, c WorkerConfig, life *proc.Scope) (*jobs.Registry, error) {
			maxWorkers, err := ResolveMaxWorkers(c.MaxWorkers)
			if err != nil {
				return nil, err
			}
			gateway, err := open(ctx, life)
			if err != nil {
				return nil, err
			}
			return assemble(ctx, pool, maxWorkers, gateway)
		},
	}
}
