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

func (h Handler) CheckOrderedAccess(ctx context.Context, pool *pgxpool.Pool) error {
	if !h.Ordered() {
		return configerr.ErrAssembly
	}
	continuation := h.ordered.hasContinuation()
	start := time.Now()
	err := postgres.CheckAccess(ctx, pool, `SELECT has_table_privilege('app.inbox_revisions','SELECT')
		AND has_column_privilege('app.inbox_revisions','status','UPDATE')
		AND (SELECT bool_and(has_column_privilege('app.inbox_revisions',col,'INSERT'))
			FROM unnest(ARRAY['logical_consumer','event_id','entity','revision','delivery']) col)
		AND EXISTS (SELECT FROM information_schema.views WHERE table_schema='app' AND table_name='inbox_revisions'
			AND is_updatable='YES' AND is_insertable_into='YES')
		AND (SELECT count(*)=2 FROM information_schema.columns WHERE table_schema='app' AND table_name='inbox_revisions'
			AND ((column_name='ready' AND data_type='boolean') OR (column_name='received_at' AND data_type='timestamp with time zone')))
		AND EXISTS (SELECT FROM information_schema.columns WHERE table_schema='app' AND table_name='inbox_revisions'
			AND column_name='continuation_id')=$1`, continuation)
	accessDenied := errors.Is(postgres.RequiredAccessError(ctx, err), postgres.ErrTarget)
	obs := postgres.Observer{Pool: pool, Message: "inbox_database"}
	err = obs.Observe(ctx, "ordered_access", start, err)
	if accessDenied {
		return ErrAccess
	}
	if err != nil {
		return err
	}
	if continuation {
		return CheckAccess(ctx, pool, h.ordered.access)
	}
	return nil
}

func CheckRedriveAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return checkAccess(ctx, pool, "redrive_access", accessSQL+`
		AND has_column_privilege('app.inbox_quarantine', 'resolution_state', 'UPDATE')`)
}
