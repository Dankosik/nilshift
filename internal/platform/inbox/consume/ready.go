package inbox

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

const accessSQL = `SELECT has_schema_privilege('app', 'USAGE')
        AND has_table_privilege('app.inbox', 'INSERT')
        AND has_table_privilege('app.inbox', 'SELECT')
        AND has_table_privilege('app.inbox_quarantine', 'INSERT')
        AND has_table_privilege('app.inbox_quarantine', 'SELECT')
        AND has_column_privilege('app.inbox_quarantine', 'last_seen_at', 'UPDATE')
        AND has_column_privilege('app.inbox_quarantine', 'attempt_count', 'UPDATE')`

var (
	ErrConfig = configerr.New("inbox")
	ErrAccess = errors.New("inbox_access_failed")
)

func CheckAccess(ctx context.Context, pool *pgxpool.Pool, query string) error {
	if strings.TrimSpace(query) == "" {
		return configerr.ErrAssembly
	}
	return checkAccess(ctx, pool, "handler_access", query)
}

func checkAccess(ctx context.Context, pool *pgxpool.Pool, phase, query string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now()
	err := postgres.CheckAccess(ctx, pool, query)
	obs := postgres.Observer{Pool: pool, Message: "inbox_database"}
	err = obs.Observe(ctx, phase, start, err)
	if errors.Is(err, postgres.ErrTarget) || postgres.IsInsufficientPrivilege(err) {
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
	return CheckAccess(ctx, pool, accessSQL+`
		AND has_column_privilege('app.inbox_quarantine', 'resolution_state', 'UPDATE')`)
}
