package receiver

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/access"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/examples/invitations/jobs/webhooks/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/webhook/ingest/resendpost"
	"example.com/backend/internal/platform/webhook/resendhook"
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
	return func(mux *http.ServeMux, pool *pgxpool.Pool, c Config, scope *proc.Scope) (bearerapi.Checks, error) {
		checks, err := mailapi.Mount()(mux, pool, c.MailConfig, scope)
		if err != nil {
			return bearerapi.Checks{}, err
		}
		checks.SignedPOST = subscription.SignedPOST(pool, api.ReceiveResendEventPattern, c.MaxBytes, access.Writes().Reserve())
		return checks, nil
	}, nil
}
