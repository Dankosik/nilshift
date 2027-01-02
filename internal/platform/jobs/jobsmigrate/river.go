// Package jobsmigrate applies River's PostgreSQL schema migrations in schema
// "app" and constructs least-privilege post-migration checks for worker and
// application producer roles.
package jobsmigrate

import (
	"cmp"
	"context"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"example.com/backend/internal/platform/postgres/migrate"
)

// WorkerOnly returns a [migrate.River] specification that applies River
// migrations and verifies least-privilege grants when only "<db>_worker"
// accesses River tables.
func WorkerOnly() migrate.River {
	return migrate.River{
		Apply:      Apply,
		Privileges: migrate.Check{Name: "river.worker", Requires: "worker", SQL: verifyWorkerOnlySQL},
	}
}

// AppEnqueue returns a [migrate.River] specification that applies River
// migrations and verifies least-privilege grants for both "<db>_worker" and an
// enqueue-capable "<db>_app" role.
func AppEnqueue() migrate.River {
	return migrate.River{
		Apply:      Apply,
		Privileges: migrate.Check{Name: "river.app_producer", Requires: "app", SQL: verifyWorkerWithAppEnqueueSQL},
	}
}

// AppProducer returns [migrate.Options] wiring the "app" and "worker" roles
// with [AppEnqueue] verification on top of base.
func AppProducer(owner string, base migrate.Input) migrate.Options {
	return migrate.Options{
		Owner: owner,
		Roles: []string{"app", "worker"},
		Base:  base,
		River: AppEnqueue(),
	}
}

// Apply runs River's "main" migration line up to latest in schema "app" and
// validates the resulting schema state, returning [migrate.ErrPostconditions]
// if validation reports an incomplete or unexpected schema.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if pool == nil {
		return migrate.ErrSources
	}
	m, err := rivermigrate.New(riverpgxv5.New(pool), &rivermigrate.Config{
		Line:   "main",
		Schema: "app",
		Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		return err
	}
	if _, err := m.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return err
	}
	res, err := m.Validate(ctx, nil)
	if err != nil {
		return cmp.Or(ctx.Err(), err)
	}
	if !res.OK {
		return cmp.Or(ctx.Err(), migrate.ErrPostconditions)
	}
	return nil
}
