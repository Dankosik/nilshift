package resendpost

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
)

var errAPIConfig = configerr.New("api")

type Subscription struct {
	endpoint   *resendhook.Endpoint
	recipients *resendhook.Recipients
}

func Prepare(source resendhook.Source, signingSecretFiles []string) (*Subscription, error) {
	recipients, err := source.Open()
	if err != nil {
		if issue := resendhook.RecipientKeyFileConfigError(err, errAPIConfig); issue != nil {
			return nil, issue
		}
		return nil, errAPIConfig.Field("Source", configerr.Invalid)
	}
	secrets := make([]string, len(signingSecretFiles))
	for i, path := range signingSecretFiles {
		secrets[i], err = secretfile.Read(path)
		if err != nil {
			return nil, errAPIConfig.Field("SigningSecretFiles", configerr.FileReason(err, secretfile.ErrInvalid))
		}
	}
	endpoint, err := resendhook.New(recipients, secrets...)
	if err != nil {
		return nil, errAPIConfig.Field("SigningSecretFiles", configerr.Invalid)
	}
	return &Subscription{endpoint: endpoint, recipients: recipients}, nil
}

func (s *Subscription) SignedPOST(pool *pgxpool.Pool, pattern string, maxBytes int64, reserve time.Duration) func(context.Context) (string, http.Handler, error) {
	return func(ctx context.Context) (string, http.Handler, error) {
		if s == nil || s.endpoint == nil || s.recipients == nil {
			return "", nil, ingest.ErrConfig
		}
		handler, err := ingest.New(ctx, pool, maxBytes, reserve, verify(s.endpoint), s.recipients.Equivalent)
		return pattern, handler, err
	}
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
