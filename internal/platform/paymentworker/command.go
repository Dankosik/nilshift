package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/proc"
)

type WorkerConfig struct {
	jobs.Config `yaml:",inline"`
	MaxWorkers  int `yaml:"MaxWorkers"`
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
