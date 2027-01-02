// Package receiver runs the dedicated HTTPS Stripe webhook intake server for
// test-mode paystripe databases.
//
// Live-mode sources are rejected; requests are accepted only on POST
// /webhooks/stripe under the least-privilege paystripe_webhook role.
package receiver

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
)

// Config configures the dedicated HTTPS test-mode Stripe webhook receiver.
type Config struct {
	service.Server `yaml:",inline"`
	TLS            web.TLS           `yaml:"TLS"`
	Postgres       postgres.Config   `yaml:"Postgres"`
	Telemetry      *telemetry.Config `yaml:"Telemetry"`
	Stripe         stripe.Config     `yaml:"Stripe"`
}

// Path is the sole HTTP request URI accepted by the Stripe webhook receiver.
const Path = "/webhooks/stripe"

var errConfig = configerr.New("stripe_webhook")

// Validate checks HTTPS server settings, write timeout budgets, Scope
// (empty or "payments"), test-mode-only LiveMode == false, and optional
// telemetry settings.
func (c Config) Validate() error {
	if err := web.ValidateHTTPS(c.Server); err != nil {
		return err
	}
	switch {
	case postgres.DefaultWriteBudget().ValidateTimeout(c.TimeoutMillis) != nil:
		return fmt.Errorf("%w: %w", errConfig.Field("TimeoutMillis", configerr.Conflict), ingest.ErrConfig)
	case c.Stripe.Source.Scope != "" && c.Stripe.Source.Scope != paymentstate.StripeWebhookScope:
		return fmt.Errorf("%w: %w", errConfig.Field("Stripe.Source.Scope", configerr.Invalid), ingest.ErrConfig)
	case c.Stripe.Source.LiveMode:
		return fmt.Errorf("%w: %w", errConfig.Field("Stripe.Source.LiveMode", configerr.Unsupported), ingest.ErrConfig)
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

// Main runs the test-mode Stripe webhook receiver CLI for the paystripe owner.
func Main(serviceName string) {
	pgapi.Command(paymentstate.StripeOwner, "", func(ctx context.Context, c Config) error {
		return run(ctx, serviceName, c)
	})
}

// Run validates c and runs the managed HTTPS Stripe webhook receiver until ctx
// is canceled, connecting as the dedicated pgapi.Webhook role.
func Run(ctx context.Context, serviceName string, c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return run(ctx, serviceName, c)
}

func run(ctx context.Context, serviceName string, c Config) error {
	v, tls, err := prepare(c)
	if err != nil {
		return err
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: paymentstate.StripeOwner, ServiceName: cmp.Or(serviceName, paymentstate.StripeOwner+"-webhook"),
		StartupTimeout: 10 * time.Second, Role: pgapi.Webhook,
		Postgres: c.Postgres, Telemetry: c.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*web.Server, error) {
		return mount(startup, pool, c, v, tls)
	})
}

// Mount validates c, checks database privileges on pool, and constructs a
// probe-free HTTPS *web.Server serving the Stripe webhook Endpoint.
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
	v, err := Prepare(c.Stripe)
	return v, tls, err
}

func mount(ctx context.Context, pool *pgxpool.Pool, c Config, v *stripe.Verifier, tls web.Option) (*web.Server, error) {
	endpoint, err := Endpoint(ctx, pool, v, c.MaxBytes, postgres.DefaultWriteBudget().CommitReserve)
	if err != nil {
		return nil, err
	}
	return web.New(c.Server, endpoint, tls, web.WithoutProbes())
}
