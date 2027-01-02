package notes

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	schema "example.com/backend/tests/integration/notes"
	"example.com/backend/tests/integration/notes/internal/api"
)

const scopeRead = "notes.read"

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "notes", ServiceName: "notes-api", StartupTimeout: 3 * time.Second,
		Scope: scopeRead, Writes: []postgres.WriteBudget{writes},
	}
}

func Mount(pool *pgxpool.Pool, c bearerapi.Config, _ *proc.Scope) (bearerapi.API, error) {
	s := server{notes: Notes{DB: pool}, maxBytes: c.MaxBytes, reads: policy(scopeRead), writes: policy(scopeRead, "notes.write")}
	routes := web.Routes{Register: api.Register(&s), Policies: map[string]web.RoutePolicy{
		api.OperationGetNote:    s.reads.Route(),
		api.OperationRenameNote: s.writes.Route(),
	}}
	return bearerapi.API{
		Routes: []web.Routes{routes},
		Schema: func(ctx context.Context) error { return postgres.CheckAccess(ctx, pool, schema.VerifySQL) },
		Access: s.notes.Check,
	}, nil
}

func policy(scopes ...string) *web.ActorPolicy[Identity] {
	return bearer.ActorPolicy(scopes, func(_ context.Context, caller identity.Access) (Identity, error) {
		return Identity{Issuer: caller.Issuer, Subject: caller.Subject}, nil
	}, Problem)
}
