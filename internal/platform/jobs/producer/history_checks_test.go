package producer_test

import (
	"context"

	"example.com/backend/internal/platform/postgres"
)

const historyAccess = `has_table_privilege('app.estimate_history_access', 'SELECT')
	AND NOT has_any_column_privilege('app.estimate_history_access', 'INSERT,UPDATE')
	AND NOT pg_has_role('estimates_history_admin', 'MEMBER')
	AND ARRAY(SELECT attname::text FROM pg_catalog.pg_attribute
		WHERE attrelid = 'app.estimate_history_access'::regclass
		AND atttypid = 'uuid'::regtype AND attnotnull AND NOT attisdropped)
		@> ARRAY['tenant_id','employee_id','estimate_id']`

func requirements(db postgres.Observer) (postgres.Checks, error) {
	if err := revokeAll.Validate(); err != nil {
		return postgres.Checks{}, err
	}
	const access = managementAccess + ` AND ` + historyAccess + `
		AND has_table_privilege('app.estimate_history_access', 'DELETE')`
	return managementChecks(db, func(ctx context.Context) error {
		if err := postgres.CheckWriteAccess(ctx, db.Pool, access); err != nil {
			return err
		}
		return postgres.CheckInsertColumns(ctx, db.Pool, "app.estimate_approvals",
			"tenant_id", "employee_id", "request_key", "estimate_id", "revision", "amount_minor")
	})
}
