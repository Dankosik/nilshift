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
}

type args struct{}

func (args) Kind() string { return "attachment_reconcile_v1" }

func Prepare(_ context.Context, c Config, scope *proc.Scope) (jobs.Assemble, error) {
	prepared, err := versionsweep.Prepare(scope, c.Config)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
		w, err := Open(ctx, pool, prepared)
		if err != nil {
			return nil, err
		}
		registry := jobs.NewRegistry()
		return registry, versionsweep.Register[args](registry, "attachments", w)
	}, nil
}

func Open(ctx context.Context, pool *pgxpool.Pool, prepared *versionsweep.Prepared) (*versionsweep.Reconciler, error) {
	return prepared.Open(ctx, pool, versionsweep.Policy{
		CursorTable: versionsweep.Attachments, Prefix: objectkey.Prefix, CheckAccess: CheckAccess, ExpireTx: Expire,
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
