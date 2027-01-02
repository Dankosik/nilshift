package payworker

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/proc"
)

// WorkerConfig configures a managed River payment worker process.
type WorkerConfig struct {
	jobs.Config `yaml:",inline"`
	// MaxWorkers sets River worker concurrency (1..10); zero defaults to 2.
	MaxWorkers int `yaml:"MaxWorkers"`
}

// Validate checks that MaxWorkers is within supported limits.
func (c WorkerConfig) Validate() error {
	_, err := ResolveMaxWorkers(c.MaxWorkers)
	return err
}

// WorkerCommand builds a managed jobs.Command for the standard payments
// database that opens Gateway with open and registers settlement and
// reconciliation workers for plan.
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
