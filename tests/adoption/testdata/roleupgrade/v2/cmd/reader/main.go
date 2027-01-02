package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/rolehandoff/internal/platform/postgres"
	"example.org/rolehandoff/internal/platform/proc"
	"example.org/rolehandoff/internal/platform/service/strict"
	"example.org/rolehandoff/internal/platform/web"
	"example.org/rolehandoff/internal/platform/web/pgapi"
)

const querySQL = `SELECT permit_id, code, status, release_tag FROM app.permit_board WHERE tenant_id = $1 AND permit_id = $2`

func main() {
	profile := pgapi.Profile{
		Owner:          "handoff",
		ServiceName:    "handoff-reader",
		ConfigFile:     "etc/reader.yaml",
		StartupTimeout: 5 * time.Second,
		Role:           pgapi.Reader,
		ReaderView:     "permit_board",
	}
	pgapi.MainLocal(profile, func(mux *http.ServeMux, pool *pgxpool.Pool, _ pgapi.LocalConfig, _ *proc.Scope) (postgres.Checks, error) {
		mux.HandleFunc("GET /v1/permits/{tenant}/{id}", func(w http.ResponseWriter, r *http.Request) {
			if !web.RequirePathOnly(w, r) {
				return
			}
			tenant := r.PathValue("tenant")
			id := r.PathValue("id")
			if !strict.ValidUUID(tenant) || !strict.ValidUUID(id) {
				web.Problem(w, http.StatusBadRequest)
				return
			}
			var out struct {
				PermitID   string `json:"permit_id"`
				Code       string `json:"code"`
				Status     string `json:"status"`
				ReleaseTag string `json:"release_tag"`
			}
			err := pool.QueryRow(r.Context(), querySQL, tenant, id).Scan(&out.PermitID, &out.Code, &out.Status, &out.ReleaseTag)
			switch {
			case err == nil:
				web.JSON(w, http.StatusOK, out)
			case errors.Is(err, pgx.ErrNoRows):
				web.Problem(w, http.StatusNotFound)
			default:
				web.Problem(w, http.StatusServiceUnavailable)
			}
		})
		return postgres.Checks{
			Schema: func(ctx context.Context) error {
				return postgres.CheckAccess(ctx, pool, `SELECT pg_typeof((NULL::app.permit_board).tenant_id) = 'uuid'::regtype
					AND pg_typeof((NULL::app.permit_board).permit_id) = 'uuid'::regtype
					AND pg_typeof((NULL::app.permit_board).code) = 'text'::regtype
					AND pg_typeof((NULL::app.permit_board).status) = 'text'::regtype
					AND pg_typeof((NULL::app.permit_board).release_tag) = 'text'::regtype`)
			},
			Access: func(ctx context.Context) error {
				_, err := pool.Exec(ctx, querySQL+" LIMIT 0", nil, nil)
				return err
			},
		}, nil
	})
}
