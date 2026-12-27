package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/examples/payments/stripe/internal/api"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

type Config struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS           `yaml:"TLS"`
	Postgres       postgres.Config   `yaml:"Postgres"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
	Stripe         stripe.Config     `yaml:"Stripe"`
}

const commitReserve = 550 * time.Millisecond

var errConfig = configerr.New("stripe_webhook")

func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	switch {
	case time.Duration(c.TimeoutMillis)*time.Millisecond <= commitReserve:
		return fmt.Errorf("%w: %w", errConfig.Field("TimeoutMillis", configerr.Conflict), ingest.ErrConfig)
	case c.Stripe.Source.Scope != paymentstate.StripeWebhookScope:
		return fmt.Errorf("%w: %w", errConfig.Field("Stripe.Source.Scope", configerr.Invalid), ingest.ErrConfig)
	case c.Stripe.Source.LiveMode:
		return fmt.Errorf("%w: %w", errConfig.Field("Stripe.Source.LiveMode", configerr.Unsupported), ingest.ErrConfig)
	}
	if c.Telemetry != nil {
		return c.Telemetry.Validate()
	}
	return nil
}

func Run(ctx context.Context, c Config) error {
	return pgapi.Run(ctx, pgapi.Options{
		Owner: paymentstate.StripeOwner, ServiceName: "payments-stripe-webhook", StartupTimeout: 10 * time.Second,
		Postgres: c.Postgres, Telemetry: c.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
		server, err := Mount(startup, pool, c)
		return server, nil, err
	})
}

func Mount(ctx context.Context, pool *pgxpool.Pool, c Config) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	v, err := stripe.New(c.Stripe)
	if err != nil {
		return nil, err
	}
	if err := paymentstate.CheckStripe(ctx, pool, c.Stripe.Source.AccountID); err != nil {
		return nil, err
	}
	receive, err := ingest.New(ctx, pool, c.MaxBytes, commitReserve, func(header http.Header, body []byte) ingest.Notice[stripe.Notice] {
		n, err := v.Verify(header, body)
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
	mux := api.HandlerWithOptions(subscription{receive}, api.StdHTTPServerOptions{ErrorHandlerFunc: web.BindingError})
	return web.New(c.Server, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != api.ReceiveStripePath {
			web.Problem(w, http.StatusNotFound)
			return
		}
		mux.ServeHTTP(w, r)
	}), web.WithTLS(c.TLS), web.WithoutProbes())
}

type subscription struct{ receive http.Handler }

func (s subscription) ReceiveStripe(w http.ResponseWriter, r *http.Request) {
	s.receive.ServeHTTP(w, r)
}
