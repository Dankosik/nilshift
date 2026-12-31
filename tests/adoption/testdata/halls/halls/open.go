package halls

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/halls/internal/platform/idempotency/command"
	"example.org/halls/internal/platform/postgres"
)

var Hall = postgres.TableAccess{Table: "app.hall", Select: true, Update: []string{"name", "revision"}}

const SchemaSQL = `SELECT
	pg_typeof((NULL::app.hall).tenant_id)='uuid'::regtype
	AND pg_typeof((NULL::app.hall).id)='uuid'::regtype
	AND pg_typeof((NULL::app.hall).name)='text'::regtype
	AND pg_typeof((NULL::app.hall).revision)='bigint'::regtype
	AND EXISTS (SELECT FROM pg_catalog.pg_attribute
		WHERE attrelid='app.hall_editor'::regclass AND attname='lock_anchor' AND attgenerated='v')`

func Open(ctx context.Context, pool *pgxpool.Pool) (Service, postgres.Checks, error) {
	observer := postgres.Observer{Pool: pool}
	db, err := postgres.DefaultWriteBudget().Bind(2000, observer)
	if err != nil {
		return Service{}, postgres.Checks{}, err
	}
	checks := command.WithReceipts(observer, postgres.Checks{
		Schema: func(ctx context.Context) error {
			return postgres.CheckAccess(ctx, pool, SchemaSQL)
		},
		Access: func(ctx context.Context) error {
			for _, table := range append(GrantTables(), Hall) {
				if err := table.CheckAccess(ctx, pool); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err := checks.Startup(ctx); err != nil {
		return Service{}, postgres.Checks{}, err
	}
	return Service{DB: db}, checks, nil
}
