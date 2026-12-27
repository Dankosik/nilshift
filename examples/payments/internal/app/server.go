package app

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

type Config struct {
	pgapi.LocalConfig `yaml:",inline"`
	TenantID          string `yaml:"TenantID"`
	PrincipalID       string `yaml:"PrincipalID"`
}

var ErrConfig = configerr.New("payments")

func (c Config) Validate() error {
	if err := c.LocalConfig.Validate(); err != nil {
		return err
	}
	if svc.Writes().ValidateTimeout(c.TimeoutMillis) != nil {
		return ErrConfig.Field("TimeoutMillis", configerr.Conflict)
	}
	if !strict.ValidUUID(c.TenantID) {
		return ErrConfig.Field("TenantID", configerr.Invalid)
	}
	if !strict.ValidUUID(c.PrincipalID) {
		return ErrConfig.Field("PrincipalID", configerr.Invalid)
	}
	if c.Telemetry != nil {
		return c.Telemetry.ValidateSettings()
	}
	return nil
}

func Mount(c service.LocalConfig, paymentSvc *svc.Service, actor svc.Actor) (*web.Server, error) {
	if paymentSvc == nil {
		return nil, configerr.ErrAssembly
	}
	mux := http.NewServeMux()
	register(mux, c, paymentSvc, actor)
	return web.New(web.LocalServer(c), mux, web.WithNoStore(), web.WithReady(paymentSvc.Ready))
}

func register(mux *http.ServeMux, c service.LocalConfig, paymentSvc *svc.Service, actor svc.Actor) {
	api.HandlerWithOptions(&demoServer{service: paymentSvc, actor: actor, limit: c.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
}

func Main() {
	pgapi.Command(paymentstate.Owner, func(ctx context.Context, c Config) error { return run(ctx, c, "") })
}

func Run(ctx context.Context, c Config) error {
	if err := c.Validate(); err != nil {
		return configerr.Validation(err)
	}
	return run(ctx, c, "")
}

type StripeConfig struct {
	Config    `yaml:",inline"`
	AccountID string `yaml:"AccountID"`
}

func MainStripe() {
	pgapi.Command(paymentstate.StripeOwner, func(ctx context.Context, c StripeConfig) error {
		if c.AccountID == "" {
			return ErrConfig.Field("AccountID", configerr.Required)
		}
		return run(ctx, c.Config, c.AccountID)
	})
}

func run(ctx context.Context, c Config, accountID string) error {
	owner, newService := paymentstate.Owner, svc.New
	if accountID != "" {
		owner = paymentstate.StripeOwner
		newService = func(pool *pgxpool.Pool) (*svc.Service, error) {
			return svc.NewStripe(pool, accountID)
		}
	}
	return pgapi.RunLocal(ctx, pgapi.Profile{
		Owner: owner, ServiceName: owner + "-api", StartupTimeout: 10 * time.Second, Role: pgapi.App,
	}, c.LocalConfig, func(startup context.Context, mux *http.ServeMux, pool *pgxpool.Pool, local pgapi.LocalConfig, _ *proc.Scope) (func(context.Context) error, error) {
		paymentSvc, err := newService(pool)
		if err != nil {
			return nil, err
		}
		if err := paymentSvc.CheckStartup(startup); err != nil {
			return nil, err
		}
		register(mux, local.LocalConfig, paymentSvc, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
		return paymentSvc.CheckAccess, nil
	})
}
