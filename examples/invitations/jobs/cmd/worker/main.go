package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/internal/platform/workerhttp"
)

type config struct {
	resendworker.Config `yaml:",inline"`
	Diagnostics         *service.LocalConfig `yaml:"Diagnostics"`
	sender              *resend.Client
}

func (c config) Validate() error {
	if c.Diagnostics != nil {
		return c.Diagnostics.Validate()
	}
	return nil
}

func main() {
	jobs.Command[config]{
		Owner:      "invitations",
		ConfigFile: "examples/invitations/jobs/cmd/worker/worker.yaml",
		Postgres:   func(c *config) postgres.Config { return c.Postgres },
		Telemetry:  func(c *config) *telemetry.Config { return c.Telemetry },
		Prepare: func(_ context.Context, c *config, life *proc.Scope) error {
			var err error
			c.sender, err = c.Prepare(life)
			return err
		},
		Diagnostics: func(ctx context.Context, c config, run func(context.Context, worker.BeforeIntake) error) error {
			return workerhttp.RunLocal(ctx, c.Diagnostics, run)
		},
		Assemble: func(ctx context.Context, pool *pgxpool.Pool, c config, life *proc.Scope) (*jobs.Registry, error) {
			local := resendworker.Local{CheckAccess: prepare.CheckSourceAccess, PrepareTx: prepare.Prepare}
			return local.Assemble(ctx, pool, c.sender, c.MaxWorkers, c.sender.Timeout(), life)
		},
	}.Main()
}
