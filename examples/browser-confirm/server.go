package browserconfirm

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/browserapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func New(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, error) {
	if err := postgres.DefaultWriteBudget().ValidateTimeout(c.TimeoutMillis); err != nil {
		return nil, err
	}
	site := browserapi.Site{
		Accounts:    svc.Employees,
		CheckAccess: svc.CheckAccess,
		Mount: func(mux *http.ServeMux, pool *pgxpool.Pool, c service.Server) error {
			return handler.Mount(mux, svc.New(pool, c.MaxBytes))
		},
	}
	return site.Local(c, cfg, trust, pool)
}
