package receiver

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/internal/platform/webhook/stripe"
)

func paymentSource(source stripe.Source) bool {
	return !source.LiveMode && source.Scope == paymentstate.StripeWebhookScope
}

func Prepare(config stripe.Config) (*stripe.Verifier, error) {
	if config.Source.Scope == "" {
		config.Source.Scope = paymentstate.StripeWebhookScope
	}
	if !paymentSource(config.Source) {
		return nil, ingest.ErrConfig
	}
	return stripe.New(config)
}

func Endpoint(ctx context.Context, pool *pgxpool.Pool, verifier *stripe.Verifier, maxBytes int64, commitReserve time.Duration) (http.Handler, error) {
	if verifier == nil || pool == nil {
		return nil, ingest.ErrConfig
	}
	source := verifier.Source()
	if !paymentSource(source) {
		return nil, ingest.ErrConfig
	}
	if err := paymentstate.CheckStripe(ctx, pool, source.AccountID); err != nil {
		return nil, err
	}
	const verify = "SELECT current_user='paystripe_webhook' AND " + schema.AppReceiptsDeniedSQL + " AND " + paymentstate.StripeWebhookAccessSQL
	if err := postgres.CheckAccess(ctx, pool, verify); err != nil {
		return nil, err
	}
	receive, err := ingest.New(ctx, pool, maxBytes, commitReserve, func(header http.Header, body []byte) ingest.Notice[stripe.Notice] {
		n, err := verifier.Verify(header, body)
		notice := ingest.Notice[stripe.Notice]{SourceID: n.Source.ID(), EventID: n.EventID, Type: n.Type, OccurredAt: n.Created, Version: n.Version, Projection: n}
		switch {
		case err == nil:
			notice.Status = ingest.Supported
		case errors.Is(err, stripe.ErrUnsubscribed):
			notice.Status = ingest.Unsubscribed
		case errors.Is(err, stripe.ErrProjection):
			notice.Status = ingest.Incompatible
		}
		return notice
	}, stripe.Notice.Equivalent)
	if err != nil {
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
