package inbox

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

const accessSQL = `SELECT has_schema_privilege('app', 'USAGE')
        AND has_table_privilege('app.inbox', 'INSERT')
        AND has_table_privilege('app.inbox', 'SELECT')
        AND has_table_privilege('app.inbox_quarantine', 'INSERT')
        AND has_table_privilege('app.inbox_quarantine', 'SELECT')`

var (
	ErrConfig = configerr.New("inbox")
	ErrAccess = errors.New("inbox_access_failed")
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string) error {
	if strings.TrimSpace(query) == "" {
		return configerr.ErrAssembly
	}
	err := probe(ctx, pool, "handler_access", query)
	if postgres.IsAccessDenied(err) {
		return ErrAccess
	}
	return err
}

func probe(ctx context.Context, pool *pgxpool.Pool, phase, query string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	obs := postgres.Observer{Pool: pool, Message: "inbox_database"}
	return obs.CheckAccess(ctx, phase, query)
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool, phase, query string) error {
	err := probe(ctx, pool, phase, query)
	if postgres.IsRequiredAccessFailure(err) {
		return ErrAccess
	}
	return err
}

func CheckInboxAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if err := checkAccess(ctx, pool, "inbox_writable", "SELECT "+postgres.WritableSQL); err != nil {
		return err
	}
	return checkAccess(ctx, pool, "inbox_access", accessSQL)
}

func CheckRedriveAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkAccess(ctx, pool, "redrive_access", accessSQL+`
		AND has_column_privilege('app.inbox_quarantine', 'resolution_state', 'UPDATE')`)
}
