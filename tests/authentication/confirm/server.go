package browserconfirm

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/browserapi"
	"example.com/backend/tests/authentication/confirm/internal/handler"
	"example.com/backend/tests/authentication/confirm/internal/svc"
)

func New(c service.LocalConfig, cfg browser.Config, trust *identity.Trust, pool *pgxpool.Pool) (*web.Server, *proc.Resources, error) {
	confirmation, err := svc.New(pool, c.MaxBytes, c.TimeoutMillis)
	if err != nil {
		return nil, nil, err
	}
	site := browserapi.Site[browserapi.Config]{
		Accounts:    browser.Accounts{Lookup: svc.LookupEmployee},
		CheckAccess: svc.CheckAccess,
		Mount: func(mux *http.ServeMux, _ *pgxpool.Pool, _ browserapi.Config, _ *proc.Scope) error {
			return handler.Mount(mux, confirmation)
		},
	}
	return browserapi.Local(c, cfg, trust, pool, site)
}
