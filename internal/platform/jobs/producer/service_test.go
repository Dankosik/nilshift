package producer_test

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs/producer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/strict"
)

type Employee struct {
	TenantID string
	ID       string
}

func (e Employee) Valid() bool {
	return strict.ValidUUID(e.TenantID) && strict.ValidUUID(e.ID)
}

type Service struct {
	db   postgres.Operation
	jobs *river.Client[pgx.Tx]
}

func Attach(life *proc.Scope, pool *pgxpool.Pool, timeoutMillis int64) (Service, postgres.Checks, error) {
	db, err := postgres.DefaultWriteBudget().Bind(timeoutMillis, postgres.Observer{Pool: pool, Message: "estimates"})
	if err != nil {
		return Service{}, postgres.Checks{}, err
	}
	checks, err := requirements(db.Observer)
	if err != nil {
		return Service{}, postgres.Checks{}, err
	}
	jobs, err := producer.Attach(life, pool)
	if err != nil {
		return Service{}, postgres.Checks{}, err
	}
	return Service{db: db, jobs: jobs}, checks, nil
}

const approvalColumns = `
	ARRAY(SELECT attname || ' ' || atttypid::regtype FROM pg_catalog.pg_attribute
		WHERE attrelid = 'app.estimates'::regclass AND attnum > 0 AND NOT attisdropped AND attnotnull)
		@> ARRAY['tenant_id uuid', 'id uuid', 'revision bigint', 'amount_minor bigint']
	AND ARRAY(SELECT attname || ' ' || atttypid::regtype FROM pg_catalog.pg_attribute
		WHERE attrelid = 'app.estimate_access'::regclass AND attnum > 0 AND NOT attisdropped AND attnotnull)
		@> ARRAY['tenant_id uuid', 'estimate_id uuid', 'employee_id uuid', 'can_approve boolean']
	AND ARRAY(SELECT attname || ' ' || atttypid::regtype FROM pg_catalog.pg_attribute
		LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
		WHERE attrelid = 'app.estimate_approvals'::regclass AND attnum > 0 AND NOT attisdropped AND attnotnull
			AND (attname <> 'number' OR attidentity = 'a')
			AND (attname <> 'approved_at' OR pg_get_expr(adbin, adrelid) = 'clock_timestamp()'))
		@> ARRAY['number bigint', 'tenant_id uuid', 'employee_id uuid', 'request_key uuid',
			'estimate_id uuid', 'revision bigint', 'amount_minor bigint', 'approved_at timestamp with time zone']
	AND (SELECT count(*) = 2 FROM pg_catalog.pg_attribute
		WHERE attrelid IN ('app.estimates'::regclass, 'app.estimate_access'::regclass)
			AND attname = 'lock_only' AND atttypid = 'boolean'::regtype AND attgenerated = 'v')`

const approvalAccess = approvalColumns + `
	AND has_table_privilege('app.estimates','SELECT')
	AND has_any_column_privilege('app.estimates','UPDATE')
	AND has_table_privilege('app.estimate_access','SELECT')
	AND has_column_privilege('app.estimate_access','lock_only','UPDATE')
	AND has_table_privilege('app.estimate_approvals','SELECT')
	AND has_table_privilege('app.estimate_approvals','INSERT')`

func checkApprovalHistory(ctx context.Context, pool *pgxpool.Pool) error {
	err := postgres.CheckAccess(ctx, pool, `SELECT `+approvalColumns+`
		AND count(DISTINCT pg_get_constraintdef(oid)) = 2
		AND EXISTS (SELECT FROM pg_catalog.pg_trigger
			WHERE tgrelid = 'app.estimates'::regclass AND tgname = 'require_new_revision' AND tgenabled IN ('O','A'))
		FROM pg_catalog.pg_constraint
		WHERE conrelid = 'app.estimate_approvals'::regclass AND contype = 'u' AND convalidated AND NOT condeferrable
			AND pg_get_constraintdef(oid) IN (
				'UNIQUE (tenant_id, estimate_id, revision)',
				'UNIQUE (tenant_id, employee_id, request_key)')`)
	return postgres.RequiredAccessError(ctx, err)
}
