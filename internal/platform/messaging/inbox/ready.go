package inbox

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	inboxAccessSQL = `SELECT ` + postgres.WritableSQL + `
		AND has_schema_privilege('app', 'USAGE')
		AND has_table_privilege('app.inbox', 'INSERT')
		AND has_table_privilege('app.inbox', 'SELECT')
		AND has_table_privilege('app.inbox_quarantine', 'INSERT')
		AND has_table_privilege('app.inbox_quarantine', 'SELECT')`

	redriveAccessSQL = inboxAccessSQL + `
		AND has_column_privilege('app.inbox_quarantine', 'resolution_state', 'UPDATE')`
)

// CheckAccess runs a product-supplied boolean privilege query against pool,
// translating PostgreSQL access-denied errors to ErrAccess.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string) error {
	if strings.TrimSpace(query) == "" {
		return configerr.ErrAssembly
	}
	err := probeAccess(ctx, pool, "handler_access", query)
	if postgres.IsAccessDenied(err) {
		return ErrAccess
	}
	return err
}

// CheckInboxAccess verifies that pool targets a writable primary and grants
// SELECT and INSERT on app.inbox and app.inbox_quarantine.
func CheckInboxAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkRequiredAccess(ctx, pool, "inbox_access", inboxAccessSQL)
}

// CheckRedriveAccess verifies CheckInboxAccess requirements plus UPDATE on
// app.inbox_quarantine.resolution_state.
func CheckRedriveAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkRequiredAccess(ctx, pool, "redrive_access", redriveAccessSQL)
}

func probeAccess(ctx context.Context, pool *pgxpool.Pool, phase, query string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	obs := postgres.Observer{Pool: pool, Message: "inbox_database"}
	return obs.CheckAccess(ctx, phase, query)
}

func checkRequiredAccess(ctx context.Context, pool *pgxpool.Pool, phase, query string) error {
	err := probeAccess(ctx, pool, phase, query)
	if postgres.IsRequiredAccessFailure(err) {
		return ErrAccess
	}
	return err
}
