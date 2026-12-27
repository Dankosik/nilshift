package notes

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	schema "example.com/backend/examples/notes"
	"example.com/backend/examples/notes/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
)

const scopeRead = "notes.read"

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "notes", ServiceName: "notes-api", StartupTimeout: 3 * time.Second,
		Scope: scopeRead, Writes: []postgres.WriteBudget{writes},
	}
}

func Mount(mux *http.ServeMux, pool *pgxpool.Pool, c bearerapi.Config, _ *proc.Scope) (bearerapi.Checks, error) {
	s := server{notes: Notes{DB: pool}, maxBytes: c.MaxBytes, reads: policy(scopeRead), writes: policy(scopeRead, "notes.write")}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
		api.OperationGetNote:    s.reads.Route(),
		api.OperationRenameNote: s.writes.Route(),
	})
	return bearerapi.Checks{
		Schema: func(ctx context.Context) error { return postgres.CheckPredicate(ctx, pool, schema.VerifySQL) },
		Access: s.notes.Check,
	}, nil
}

func policy(scopes ...string) *web.ActorPolicy[Identity] {
	return &web.ActorPolicy[Identity]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) (Identity, error) {
			caller, ok := identity.Caller(ctx)
			if !ok || !caller.HasAllScopes(scopes) {
				return Identity{}, ErrPermission
			}
			return Identity{Issuer: caller.Issuer, Subject: caller.Subject}, nil
		},
		Problem: Problem,
	}
}
