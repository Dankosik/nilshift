package receiver

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

func paymentSource(source stripe.Source) bool {
	return !source.LiveMode && source.Scope == paymentstate.StripeWebhookScope
}

// Prepare defaults empty Scope to paymentstate.StripeWebhookScope, rejects
// LiveMode configs (test mode only), and builds a *stripe.Verifier.
func Prepare(config stripe.Config) (*stripe.Verifier, error) {
	if config.Source.Scope == "" {
		config.Source.Scope = paymentstate.StripeWebhookScope
	}
	if !paymentSource(config.Source) {
		return nil, ingest.ErrConfig
	}
	return stripe.New(config)
}

// Endpoint verifies test-mode Stripe profile and dedicated paystripe_webhook
// role grants on pool and returns an http.Handler accepting only exact POST
// requests to Path backed by webhook/ingest.
func Endpoint(ctx context.Context, pool *pgxpool.Pool, verifier *stripe.Verifier, maxBytes int64, commitReserve time.Duration) (http.Handler, error) {
	if verifier == nil {
		return nil, ingest.ErrConfig
	}
	source := verifier.Source()
	if !paymentSource(source) {
		return nil, ingest.ErrConfig
	}
	receive, err := ingest.New(ctx, pool, ingest.Config[stripe.Notice]{
		MaxBytes:      maxBytes,
		CommitReserve: commitReserve,
		Verify: func(header http.Header, body []byte) ingest.Notice[stripe.Notice] {
			return verifyStripeNotice(verifier, header, body)
		},
		Equivalent: stripe.Notice.Equivalent,
	})
	if err != nil {
		return nil, err
	}
	if err := paymentstate.CheckStripe(ctx, pool, source.AccountID); err != nil {
		return nil, err
	}
	const verify = "SELECT current_user='paystripe_webhook' AND " + schema.AppReceiptsDeniedSQL + " AND " + paymentstate.StripeWebhookAccessSQL
	if err := postgres.CheckAccess(ctx, pool, verify); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+Path, receive)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != Path {
			web.Problem(w, http.StatusNotFound)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}

func verifyStripeNotice(verifier *stripe.Verifier, header http.Header, body []byte) ingest.Notice[stripe.Notice] {
	n, err := verifier.Verify(header, body)
	var status ingest.Status
	switch {
	case err == nil:
		status = ingest.Supported
	case errors.Is(err, stripe.ErrUnsubscribed):
		status = ingest.Unsubscribed
	case errors.Is(err, stripe.ErrProjection):
		status = ingest.Incompatible
	default:
		return ingest.Notice[stripe.Notice]{}
	}
	return ingest.Notice[stripe.Notice]{
		SourceID:   n.Source.ID(),
		EventID:    n.EventID,
		Type:       n.Type,
		OccurredAt: n.Created,
		Version:    n.Version,
		Projection: n,
		Status:     status,
	}
}
