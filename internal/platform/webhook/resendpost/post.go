// Package resendpost wires verified Resend webhooks into an HTTP POST intake
// handler backed by webhook/ingest.
package resendpost

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/resendhook"
)

var errAPIConfig = configerr.New("api")

// Subscription holds a prepared Resend webhook Endpoint ready to mount as a
// signed HTTP POST intake route.
type Subscription struct {
	endpoint *resendhook.Endpoint
}

// Prepare loads recipient-witness keys from source and Svix signing secrets
// from signingSecretFiles, returning a validated Subscription.
func Prepare(source resendhook.Source, signingSecretFiles []string) (*Subscription, error) {
	recipients, err := source.Open()
	if err != nil {
		return nil, resendhook.SourceConfigError(err, errAPIConfig)
	}
	secrets := make([]string, len(signingSecretFiles))
	for i, path := range signingSecretFiles {
		secrets[i], err = secretfile.Read(path)
		if err != nil {
			return nil, errAPIConfig.File("SigningSecretFiles", err, secretfile.ErrInvalid)
		}
	}
	endpoint, err := resendhook.New(recipients, secrets...)
	if err != nil {
		return nil, errAPIConfig.Field("SigningSecretFiles", configerr.Invalid)
	}
	return &Subscription{endpoint: endpoint}, nil
}

// SignedPOST returns a route-builder callback that verifies intake database
// access on pool and binds pattern to a bounded ingest.New HTTP handler for s.
func (s *Subscription) SignedPOST(pool *pgxpool.Pool, pattern string, maxBytes int64, commitReserve time.Duration) func(context.Context) (string, http.Handler, error) {
	return func(ctx context.Context) (string, http.Handler, error) {
		if s == nil || s.endpoint == nil {
			return "", nil, ingest.ErrConfig
		}
		handler, err := ingest.New(ctx, pool, maxBytes, commitReserve, s.verify, s.endpoint.Equivalent)
		return pattern, handler, err
	}
}

func (s *Subscription) verify(h http.Header, body []byte) ingest.Notice[resendhook.Delivery] {
	n, err := s.endpoint.Verify(h, body)
	event := ingest.Notice[resendhook.Delivery]{SourceID: n.SourceID, EventID: n.EventID, Type: n.Type}
	switch {
	case err == nil:
		event.Status = ingest.Supported
		event.Version = resendhook.ProjectionVersion
		event.OccurredAt = n.Delivery.OccurredAt
		event.Projection = n.Delivery
	case errors.Is(err, resendhook.ErrUnsubscribed):
		event.Status = ingest.Unsubscribed
	case errors.Is(err, resendhook.ErrIncompatible):
		event.Status = ingest.Incompatible
	default:
		return ingest.Notice[resendhook.Delivery]{}
	}
	return event
}
