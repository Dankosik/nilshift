package app

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/paymentstate"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	service.LocalConfig `yaml:",inline"`
	Postgres            postgres.Config   `yaml:"Postgres"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
	TenantID            string            `yaml:"TenantID"`
	PrincipalID         string            `yaml:"PrincipalID"`
}

var ErrConfig = configerr.New("payments")

func Failure(err error) string {
	switch {
	case errors.Is(err, web.ErrServe):
		return web.ErrServe.Error()
	case errors.Is(err, context.Canceled):
		return "startup_canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "startup_timeout"
	}
	if diagnostic, ok := configerr.Diagnostic(err); ok {
		return diagnostic
	}
	for _, known := range []error{postgres.ErrTarget, web.ErrListen} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	switch kind, _ := postgres.Classify(context.Background(), err); kind {
	case postgres.Timeout:
		return "postgres_timeout"
	case postgres.Unavailable:
		return "postgres_unavailable"
	default:
		return "unexpected_error"
	}
}

func LoadConfig(args []string) (Config, error) {
	file, err := service.ParseConfigFlag("payments-api", "", args)
	if err != nil {
		return Config{}, err
	}
	return service.Load[Config](file)
}

func (c Config) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if time.Duration(c.TimeoutMillis)*time.Millisecond <= svc.WriteReserve {
		return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
	}
	if !strict.ValidUUID(c.TenantID) {
		return ErrConfig.Field("TenantID", configerr.Invalid)
	}
	if !strict.ValidUUID(c.PrincipalID) {
		return ErrConfig.Field("PrincipalID", configerr.Invalid)
	}
	if c.Telemetry != nil {
		if err := c.Telemetry.Validate(); err != nil {
			return err
		}
	}
	return nil
}

func Mount(c service.LocalConfig, paymentSvc *svc.Service, actor svc.Actor) (*web.Server, error) {
	if paymentSvc == nil {
		return nil, configerr.ErrAssembly
	}
	mux := http.NewServeMux()
	api.HandlerWithOptions(&demoServer{service: paymentSvc, actor: actor, limit: c.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
	return web.New(c.Server(), mux, web.WithNoStore(), web.WithReady(paymentSvc.Ready))
}

func Run(ctx context.Context, c Config) error {
	return run(ctx, c, "payments", "")
}

type StripeConfig struct {
	Config    `yaml:",inline"`
	AccountID string `yaml:"AccountID"`
}

func RunStripe(ctx context.Context, c StripeConfig) error {
	if c.AccountID == "" {
		return ErrConfig.Field("AccountID", configerr.Required)
	}
	return run(ctx, c.Config, paymentstate.StripeOwner, c.AccountID)
}

func run(ctx context.Context, c Config, owner, accountID string) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return pgapi.Run(ctx, pgapi.Options{
		Owner: owner, ServiceName: owner + "-api", StartupTimeout: 10 * time.Second,
		Postgres: c.Postgres, Telemetry: c.Telemetry,
	}, func(startup context.Context, pool *pgxpool.Pool) (*web.Server, func(), error) {
		var paymentSvc *svc.Service
		var err error
		if owner == paymentstate.StripeOwner {
			paymentSvc, err = svc.NewStripe(pool, accountID)
		} else {
			paymentSvc, err = svc.New(pool)
		}
		if err != nil {
			return nil, nil, err
		}
		if err := paymentSvc.CheckAccess(startup); err != nil {
			return nil, nil, err
		}
		server, err := Mount(c.LocalConfig, paymentSvc, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
		return server, nil, err
	})
}
