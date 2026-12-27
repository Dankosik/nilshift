package main

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/acme/internal/platform/browserapi"
	"example.org/acme/internal/platform/identity/browser"
	"example.org/acme/internal/platform/postgres"
	"example.org/acme/internal/platform/service"
	"example.org/acme/internal/platform/web"
)

func main() {
	site := browserapi.Site{Accounts: staff, CheckAccess: checkAccess, Mount: mount}
	site.Main(browserapi.Options{Owner: "staff", ServiceName: "staff-site", StartupTimeout: 5 * time.Second})
}

func staff(pool *pgxpool.Pool) browser.Accounts {
	return func(ctx context.Context, q browser.AccountQuery) (uuid.UUID, error) {
		var id uuid.UUID
		err := pool.QueryRow(ctx, "SELECT id FROM staff WHERE issuer=$1 AND subject=$2 AND active", q.Issuer, q.Subject).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil(), browser.ErrForbidden
		}
		return id, err
	}
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, `SELECT NOT EXISTS (SELECT id, issuer, subject, active FROM staff WHERE false)
		AND NOT has_any_column_privilege('staff', 'INSERT,UPDATE')`)
}

func mount(mux *http.ServeMux, _ *pgxpool.Pool, _ service.Server) error {
	mux.HandleFunc("GET /badge", func(w http.ResponseWriter, r *http.Request) {
		id, ok := browser.AccountID(r.Context())
		if !ok {
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.JSON(w, http.StatusOK, id.String())
	})
	return nil
}
