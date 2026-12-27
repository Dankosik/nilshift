package main

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/internal/platform/workerhttp"
)

type config struct {
	resendworker.Config `yaml:",inline"`
	Diagnostics         *service.LocalConfig `yaml:"Diagnostics"`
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
		Run: func(ctx context.Context, pool *pgxpool.Pool, c config) error {
			return workerhttp.RunLocal(ctx, c.Diagnostics, func(life context.Context, bindDiagnostics worker.BeforeIntake) error {
				return (resendworker.Local{
					CheckAccess:  prepare.CheckSourceAccess,
					PrepareTx:    prepare.Prepare,
					BeforeIntake: bindDiagnostics,
				}).RunWithConfig(life, pool, c.Config)
			})
		},
	}.Main()
}
