package main

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/rolehandoff/internal/platform/jobs"
	"example.org/rolehandoff/internal/platform/proc"
	"example.org/rolehandoff/permits"
)

func main() {
	jobs.Command[jobs.Config]{
		Owner:          "handoff",
		ServiceName:    "handoff-worker",
		ConfigFile:     "etc/worker.yaml",
		StartupTimeout: 5 * time.Second,
		CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
			return jobs.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.permit_fulfillment', 'SELECT')
				AND has_table_privilege('app.permit_fulfillment', 'INSERT')
				AND pg_typeof((NULL::app.permit_fulfillment).release_tag) = 'text'::regtype`)
		},
		Assemble: func(_ context.Context, _ *pgxpool.Pool, _ jobs.Config, _ *proc.Scope) (*jobs.Registry, error) {
			r := jobs.NewRegistry()
			jobs.RegisterLocal(r, 1, applyFulfillment, confirmFulfillment)
			return r, nil
		},
	}.Main()
}

func applyFulfillment(ctx context.Context, tx pgx.Tx, args permits.FulfillPermitArgs) error {
	_, err := tx.Exec(ctx, `INSERT INTO app.permit_fulfillment (tenant_id, permit_id, code, status, release_tag)
		VALUES ($1, $2, $3, 'issued', 'v2')`, args.TenantID, args.PermitID, args.Code)
	return err
}

func confirmFulfillment(ctx context.Context, tx pgx.Tx, args permits.FulfillPermitArgs) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, `SELECT EXISTS (
		SELECT FROM app.permit_fulfillment
		WHERE tenant_id = $1 AND permit_id = $2 AND code = $3 AND status = 'issued' AND release_tag = 'v2'
	)`, args.TenantID, args.PermitID, args.Code).Scan(&ok)
	return ok, err
}
