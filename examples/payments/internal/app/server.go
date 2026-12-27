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
	return nil
}

func Mount(c service.LocalConfig, paymentSvc *svc.Service, actor svc.Actor) (*web.Server, error) {
	if paymentSvc == nil {
		return nil, configerr.ErrAssembly
	}
	mux := http.NewServeMux()
	register(mux, c.MaxBytes, paymentSvc, actor)
	return web.New(web.LocalServer(c), mux, web.WithReady(paymentSvc.Ready))
}

func register(mux *http.ServeMux, limit int64, paymentSvc *svc.Service, actor svc.Actor) {
	api.HandlerWithOptions(&demoServer{service: paymentSvc, actor: actor, limit: limit}, api.StdHTTPServerOptions{
		BaseRouter:       mux,
		ErrorHandlerFunc: web.BindingError,
	})
}

func profile(owner string) pgapi.Profile {
	return pgapi.Profile{Owner: owner, ServiceName: owner + "-api", StartupTimeout: 10 * time.Second, Role: pgapi.App}
}

func Main() {
	pgapi.MainLocal(profile(paymentstate.Owner), mount)
}

func Run(ctx context.Context, c Config) error {
	return pgapi.RunLocal(ctx, profile(paymentstate.Owner), c, mount)
}

func mount(ctx context.Context, mux *http.ServeMux, pool *pgxpool.Pool, c Config, _ *proc.Scope) (func(context.Context) error, error) {
	s, err := svc.New(pool)
	if err != nil {
		return nil, err
	}
	return c.mount(ctx, mux, s)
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
	pgapi.MainLocal(profile(paymentstate.StripeOwner), func(ctx context.Context, mux *http.ServeMux, pool *pgxpool.Pool, c StripeConfig, _ *proc.Scope) (func(context.Context) error, error) {
		s, err := svc.NewStripe(pool, c.AccountID)
		if err != nil {
			return nil, err
		}
		return c.mount(ctx, mux, s)
	})
}

func (c Config) mount(ctx context.Context, mux *http.ServeMux, s *svc.Service) (func(context.Context) error, error) {
	if err := s.CheckStartup(ctx); err != nil {
		return nil, err
	}
	register(mux, c.MaxBytes, s, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
	return s.CheckAccess, nil
}
