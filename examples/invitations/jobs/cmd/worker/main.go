package main

import (
	"context"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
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
	local := resendworker.Local{CheckAccess: prepare.CheckSourceAccess, PrepareTx: prepare.Prepare}
	jobs.Command[config]{
		Owner:      "invitations",
		ConfigFile: "examples/invitations/jobs/cmd/worker/worker.yaml",
		Prepare: func(ctx context.Context, c config, life *proc.Scope) (jobs.Assemble, error) {
			return local.Prepare(ctx, c.Config, life)
		},
		RunWithDiagnostics: func(ctx context.Context, c config, run func(context.Context, worker.BeforeIntake) error) error {
			return workerhttp.RunLocal(ctx, c.Diagnostics, run)
		},
	}.Main()
}
