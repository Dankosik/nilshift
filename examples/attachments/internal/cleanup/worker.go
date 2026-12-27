package cleanup

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/attachments/internal/objectkey"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/versionsweep"
)

type Config struct {
	Postgres            postgres.Config `yaml:"Postgres"`
	versionsweep.Config `yaml:",inline"`
	Telemetry           *telemetry.Config `yaml:"Telemetry"`
	prepared            *versionsweep.Prepared
}

type args struct{}

func (args) Kind() string { return "attachment_reconcile_v1" }

func Prepare(_ context.Context, c *Config, scope *proc.Scope) error {
	var err error
	c.prepared, err = versionsweep.Prepare(scope, c.Config)
	return err
}

func Assemble(ctx context.Context, pool *pgxpool.Pool, c Config, _ *proc.Scope) (*jobs.Registry, error) {
	w, err := Open(ctx, pool, c)
	if err != nil {
		return nil, err
	}
	registry := jobs.NewRegistry()
	return registry, versionsweep.Register[args](registry, "attachments", w)
}

func Open(ctx context.Context, pool *pgxpool.Pool, c Config) (*versionsweep.Reconciler, error) {
	return c.prepared.Open(ctx, pool, versionsweep.Policy{
		Cursor: versionsweep.Attachments, Prefix: objectkey.Prefix, CheckAccess: CheckAccess, ExpireTx: Expire,
		State: func(ctx context.Context, key string) (versionsweep.State, error) {
			var state, version string
			err := pool.QueryRow(ctx, `SELECT state,COALESCE(version_id,'') FROM app.attachment_upload WHERE object_key=$1`, key).Scan(&state, &version)
			switch {
			case errors.Is(err, pgx.ErrNoRows):
				return versionsweep.State{}, nil
			case err != nil:
				return versionsweep.State{}, err
			}
			switch state {
			case "open", "verified":
				return versionsweep.Active(), nil
			case "expired":
				return versionsweep.Expired(), nil
			case "confirmed":
				return versionsweep.Pinned(version), nil
			default:
				return versionsweep.State{}, nil
			}
		},
	})
}
