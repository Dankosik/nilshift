package main

import (
	"context"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/worker/workerhttp"
	"example.com/backend/tests/integration/invitations/jobs/prepare"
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
		ConfigFile: "tests/integration/invitations/jobs/cmd/worker/worker.yaml",
		Prepare: func(ctx context.Context, c config, life *proc.Scope) (jobs.Assemble, error) {
			return local.Prepare(ctx, c.Config, life)
		},
		RunWithDiagnostics: workerhttp.Local(func(c config) *service.LocalConfig { return c.Diagnostics }),
	}.Main()
}
