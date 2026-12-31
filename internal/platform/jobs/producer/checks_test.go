package producer_test

import (
	"context"

	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
)

func requirements(db postgres.Observer) (postgres.Checks, error) {
	if err := revise.Validate(); err != nil {
		return postgres.Checks{}, err
	}
	if err := revoke.Validate(); err != nil {
		return postgres.Checks{}, err
	}
	const access = approvalAccess + `
		AND has_column_privilege('app.estimates', 'revision', 'UPDATE')
		AND has_column_privilege('app.estimates', 'amount_minor', 'UPDATE')
		AND EXISTS (SELECT FROM pg_catalog.pg_attribute WHERE attrelid = 'app.estimate_access'::regclass
			AND attname = 'can_manage' AND atttypid = 'boolean'::regtype AND attnotnull)
		AND has_table_privilege('app.estimate_access', 'DELETE')`
	return command.WithReceipts(db, postgres.Checks{
		Schema: func(ctx context.Context) error { return checkApprovalHistory(ctx, db.Pool) },
		Access: func(ctx context.Context) error { return postgres.CheckWriteAccess(ctx, db.Pool, access) },
	}), nil
}
