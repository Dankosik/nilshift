package webhook

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/stripe/internal/api"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/stripepay/receiver"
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
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

func Main() {
	pgapi.Command("payments-stripe-webhook", run)
}

func Run(ctx context.Context, c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return run(ctx, c)
}

func run(ctx context.Context, c Config) error {
	v, tls, err := prepare(c)
	if err != nil {
		return err
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: paymentstate.StripeOwner, ServiceName: "payments-stripe-webhook", StartupTimeout: 10 * time.Second,
		Postgres: c.Postgres, Telemetry: c.Telemetry, Role: pgapi.App,
	}, func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
		return mount(startup, pool, c, v, tls)
	})
}

func Mount(ctx context.Context, pool *pgxpool.Pool, c Config) (*web.Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	v, tls, err := prepare(c)
	if err != nil {
		return nil, err
	}
	return mount(ctx, pool, c, v, tls)
}

func prepare(c Config) (*stripe.Verifier, web.Option, error) {
	tls, err := web.PrepareTLS(c.TLS)
	if err != nil {
		return nil, nil, err
	}
	v, err := receiver.Prepare(c.Stripe)
	return v, tls, err
}

func mount(ctx context.Context, pool *pgxpool.Pool, c Config, v *stripe.Verifier, tls web.Option) (*web.Server, error) {
	receive, err := receiver.New(ctx, pool, v, c.MaxBytes, commitReserve)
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
	}), tls, web.WithoutProbes())
}

type subscription struct{ receive http.Handler }

func (s subscription) ReceiveStripe(w http.ResponseWriter, r *http.Request) {
	s.receive.ServeHTTP(w, r)
}
