package main

import (
	"context"
	"net/http"
	"time"
	"uuid"

	"example.org/acme/internal/platform/identity/browser"
	"example.org/acme/internal/platform/postgres"
	"example.org/acme/internal/platform/proc"
	"example.org/acme/internal/platform/web"
	"example.org/acme/internal/platform/web/browserapi"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	browserapi.Main(
		browserapi.Options{Owner: "staff", ServiceName: "staff-site", StartupTimeout: 5 * time.Second},
		browserapi.Site[browserapi.Config]{
			Home:        http.HandlerFunc(home),
			Accounts:    browser.Accounts{Lookup: lookupStaff},
			CheckAccess: checkAccess,
			Mount:       mount,
		},
	)
}

func home(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(`<a href="/auth/login">Sign in</a>`))
}

func lookupStaff(ctx context.Context, pool *pgxpool.Pool, user browser.Identity) (uuid.UUID, error) {
	var id uuid.UUID
	err := pool.QueryRow(ctx, "SELECT id FROM staff WHERE issuer=$1 AND subject=$2 AND active", user.Issuer, user.Subject).Scan(&id)
	return id, err
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return postgres.CheckAccess(ctx, pool, `SELECT NOT EXISTS (SELECT id, issuer, subject, active FROM staff WHERE false)
		AND NOT has_any_column_privilege('staff', 'INSERT,UPDATE')`)
}

func mount(mux *http.ServeMux, _ *pgxpool.Pool, _ browserapi.Config, _ *proc.Scope) error {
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
