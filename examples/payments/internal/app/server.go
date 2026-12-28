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
	"example.com/backend/internal/platform/postgres"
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
	return web.New(web.LocalServer(c), mux, web.WithReady(paymentSvc.Ready))
}

func register(mux *http.ServeMux, c service.LocalConfig, paymentSvc *svc.Service, actor svc.Actor) {
	api.HandlerWithOptions(&demoServer{service: paymentSvc, actor: actor, limit: c.MaxBytes}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
}

func profile(owner string) pgapi.Profile {
	return pgapi.Profile{
		Owner: owner, ServiceName: owner + "-api", StartupTimeout: 10 * time.Second,
		Role: pgapi.App, Writes: []postgres.WriteBudget{svc.Writes()},
	}
}

func Main() {
	pgapi.MainLocal(profile(paymentstate.Owner), "", mount)
}

func Run(ctx context.Context, c Config) error {
	return pgapi.RunLocal(ctx, profile(paymentstate.Owner), c, mount)
}

func mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, _ *proc.Scope) (pgapi.Checks, error) {
	s, err := svc.New(pool)
	if err != nil {
		return pgapi.Checks{}, err
	}
	return c.routes(mux, s), nil
}

func (c Config) routes(mux *http.ServeMux, s *svc.Service) pgapi.Checks {
	register(mux, c.LocalConfig.LocalConfig, s, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
	return pgapi.Checks{Schema: s.CheckSchema, Access: s.CheckAccess}
}

type StripeConfig struct {
	Config    `yaml:",inline"`
	AccountID string `yaml:"AccountID"`
}

func (c StripeConfig) Validate() error {
	if err := c.Config.Validate(); err != nil {
		return err
	}
	if c.AccountID == "" {
		return ErrConfig.Field("AccountID", configerr.Required)
	}
	return nil
}

func MainStripe() {
	pgapi.MainLocal(profile(paymentstate.StripeOwner), "", func(mux *http.ServeMux, pool *pgxpool.Pool, c StripeConfig, _ *proc.Scope) (pgapi.Checks, error) {
		s, err := svc.NewStripe(pool, c.AccountID)
		if err != nil {
			return pgapi.Checks{}, err
		}
		return c.routes(mux, s), nil
	})
}
