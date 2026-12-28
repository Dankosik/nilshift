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

func WorkerCommand(configFile string, open func(context.Context, *proc.Scope) (Gateway, error), plan SettlementPlan) jobs.Command[WorkerConfig] {
	if open == nil || !plan.valid() {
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
			return plan.Register(ctx, pool, maxWorkers, gateway)
		},
	}
}
