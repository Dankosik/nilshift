package receiver

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/access"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/jobs/mailapi"
	"example.com/backend/examples/invitations/jobs/resendhook"
	"example.com/backend/examples/invitations/jobs/webhooks/internal/api"
	"example.com/backend/examples/invitations/jobs/webhooks/source"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/ingest"
)

type Config struct {
	app.MailConfig     `yaml:",inline"`
	Source             source.Config `yaml:"Source"`
	SigningSecretFiles []string      `yaml:"SigningSecretFiles"`
}

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, extra *proc.Scope) (bearerapi.Checks, error) {
	checks, err := mailapi.Mount()(mux, pool, c.MailConfig, extra)
	if err != nil {
		return bearerapi.Checks{}, err
	}
	recipients, err := c.Source.Open()
	if err != nil {
		if issue := source.RecipientKeyFileConfigError(err, bearerapi.ErrConfig); issue != nil {
			return bearerapi.Checks{}, issue
		}
		return bearerapi.Checks{}, bearerapi.ErrConfig.Field("Source", configerr.Invalid)
	}
	secrets := make([]string, len(c.SigningSecretFiles))
	for i, path := range c.SigningSecretFiles {
		secrets[i], err = secretfile.Read(path)
		if err != nil {
			return bearerapi.Checks{}, bearerapi.ErrConfig.Field("SigningSecretFiles", configerr.FileReason(err, secretfile.ErrInvalid))
		}
	}
	endpoint, err := resendhook.New(recipients, secrets...)
	if err != nil {
		return bearerapi.Checks{}, bearerapi.ErrConfig.Field("SigningSecretFiles", configerr.Invalid)
	}
	checks.SignedPOST = func(ctx context.Context) (string, http.Handler, error) {
		handler, err := ingest.New(ctx, pool, c.MaxBytes, access.Writes().Reserve(), verify(endpoint), recipients.Equivalent)
		return api.ReceiveResendEventPattern, handler, err
	}
	return checks, nil
}

func verify(endpoint *resendhook.Endpoint) func(http.Header, []byte) ingest.Notice[resendhook.Delivery] {
	return func(h http.Header, body []byte) ingest.Notice[resendhook.Delivery] {
		n, err := endpoint.Verify(h, body)
		event := ingest.Notice[resendhook.Delivery]{SourceID: n.SourceID, EventID: n.EventID, Type: n.Type}
		switch {
		case errors.Is(err, resendhook.ErrIncompatible):
			event.Status = ingest.Incompatible
		case err != nil:
			return ingest.Notice[resendhook.Delivery]{}
		case n.Type != resendhook.Delivered:
			event.Status = ingest.Unsubscribed
		default:
			event.Status = ingest.Supported
			event.Version = resendhook.ProjectionVersion
			event.OccurredAt = n.Delivery.OccurredAt
			event.Projection = n.Delivery
		}
		return event
	}
}
