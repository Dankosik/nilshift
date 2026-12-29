package receiver

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/access"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/examples/invitations/jobs/webhooks/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/resendhook"
	"example.com/backend/internal/platform/webhook/resendpost"
)

type Config struct {
	app.MailConfig     `yaml:",inline"`
	Source             resendhook.Source `yaml:"Source"`
	SigningSecretFiles []string          `yaml:"SigningSecretFiles"`
}

func Prepare(c Config, _ *proc.Scope) (bearerapi.Mount[Config], error) {
	subscription, err := resendpost.Prepare(c.Source, c.SigningSecretFiles)
	if err != nil {
		return nil, err
	}
	return func(pool *pgxpool.Pool, c Config, scope *proc.Scope) (bearerapi.API, error) {
		checks, err := mailapi.Mount()(pool, c.MailConfig, scope)
		if err != nil {
			return bearerapi.API{}, err
		}
		if err := scope.Require(func(ctx context.Context) error { return schema.CheckAccess(ctx, pool) }); err != nil {
			return bearerapi.API{}, err
		}
		checks.SignedPOST = subscription.SignedPOST(pool, api.ReceiveResendEventPattern, c.MaxBytes, access.Writes().Reserve())
		return checks, nil
	}, nil
}
