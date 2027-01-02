package receiver

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/resendpost"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/jobs/mailapi"
	"example.com/backend/tests/integration/invitations/jobs/webhooks/internal/api"
)

type Config struct {
	app.Config         `yaml:",inline"`
	Source             resendhook.Source `yaml:"Source"`
	SigningSecretFiles []string          `yaml:"SigningSecretFiles"`
}

func Prepare(c Config, scope *proc.Scope) (bearerapi.BuildAPI, error) {
	subscription, err := resendpost.Prepare(c.Source, c.SigningSecretFiles)
	if err != nil {
		return nil, err
	}
	return func(pool *pgxpool.Pool) (bearerapi.API, error) {
		checks, err := mailapi.Mount()(pool, c.Config, scope)
		if err != nil {
			return bearerapi.API{}, err
		}
		if err := scope.Require(func(ctx context.Context) error { return schema.CheckAccess(ctx, pool) }); err != nil {
			return bearerapi.API{}, err
		}
		checks.SignedPOSTs = append(checks.SignedPOSTs, subscription.SignedPOST(pool, api.ReceiveResendEventPattern, c.MaxBytes, budget.DefaultWrite().CommitReserve))
		return checks, nil
	}, nil
}
