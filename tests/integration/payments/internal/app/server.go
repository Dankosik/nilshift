package app

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/payments/paymentstate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/pgapi"
	"example.com/backend/tests/integration/payments/internal/api"
	"example.com/backend/tests/integration/payments/internal/svc"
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

func mount(mux *http.ServeMux, pool *pgxpool.Pool, c Config, _ *proc.Scope) (postgres.Checks, error) {
	s, err := svc.New(pool)
	if err != nil {
		return postgres.Checks{}, err
	}
	return c.routes(mux, s), nil
}

func (c Config) routes(mux *http.ServeMux, s *svc.Service) postgres.Checks {
	register(mux, c.MaxBytes, s, svc.Actor{TenantID: c.TenantID, PrincipalID: c.PrincipalID})
	return postgres.Checks{Schema: s.CheckSchema, Access: s.CheckAccess}
}
