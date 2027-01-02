// Package schema defines runtime privilege checks and migration verification
// queries for shared webhook intake, conflict, and operator-recovery tables.
package schema

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/internal/tablecheck"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
)

// CheckAccess verifies that pool has River insert rights, enabled webhook guard
// triggers, and required intake privileges on app.webhook_events and
// app.webhook_conflicts.
func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	observer := postgres.Observer{Pool: pool}
	err := observer.CheckAccess(ctx, "webhook_access", "SELECT "+AccessSQL)
	if postgres.IsRequiredAccessFailure(err) {
		return fmt.Errorf("%w: %w", enqueue.ErrAccess, postgres.ErrTarget)
	}
	return err
}

const (
	appRoleSQL     = `(current_database() || '_app')::regrole`
	workerRoleSQL  = `(current_database() || '_worker')::regrole`
	webhookRoleSQL = `(current_database() || '_webhook')::regrole`

	workerRoleTupleSQL  = `(` + workerRoleSQL + `, true)`
	appRoleTupleSQL     = `(` + appRoleSQL + `, false)`
	webhookRoleTupleSQL = `(` + webhookRoleSQL + `, false)`

	guardTriggersSQL = `EXISTS (
		SELECT FROM pg_trigger
		WHERE tgrelid = 'app.river_job'::regclass
			AND tgname = 'webhook_attempt_guard'
			AND tgenabled IN ('O', 'A')
	) AND EXISTS (
		SELECT FROM pg_trigger
		WHERE tgrelid = 'app.webhook_events'::regclass
			AND tgname = 'webhook_event_guard'
			AND tgenabled IN ('O', 'A')
	)`

	receiptColumnGrantsSQL = `has_table_privilege(login, 'app.webhook_events', 'SELECT')
		AND has_table_privilege(login, 'app.webhook_conflicts', 'SELECT')
		AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
		AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
		AND has_column_privilege(login, attrelid, attnum, 'INSERT') = (
			NOT worker AND CASE attrelid
				WHEN 'app.webhook_events'::regclass THEN attname IN (
					'id', 'source_id', 'provider_event_id', 'event_type',
					'body_hash', 'occurred_at', 'projection_version', 'projection'
				)
				ELSE attname IN (
					'id', 'receipt_id', 'reason', 'event_type',
					'body_hash', 'projection_version', 'projection'
				)
			END
		)
		AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = (
			attrelid = 'app.webhook_events'::regclass AND (
				attname IN ('state', 'blocked_reason')
				OR (worker AND attname IN ('outcome', 'reference', 'completed_at'))
				OR (NOT worker AND attname = 'river_job_id')
			)
		)`

	receiptColumnsClauseSQL = ` CROSS JOIN pg_catalog.pg_attribute
	WHERE attrelid IN ('app.webhook_events'::regclass, 'app.webhook_conflicts'::regclass)
		AND attnum > 0
		AND NOT attisdropped`

	operatorAllowedRightsSQL = `SELECT login
	FROM (SELECT to_regrole(current_database() || '_operator') AS login) op
	WHERE login IS NOT NULL
		AND NOT EXISTS (
			SELECT FROM pg_catalog.pg_attribute
			WHERE attrelid IN ('app.webhook_events'::regclass, 'app.webhook_conflicts'::regclass)
				AND attnum > 0
				AND NOT attisdropped
				AND (
					has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
					OR has_column_privilege(login, attrelid, attnum, 'INSERT,REFERENCES')
					OR (
						has_column_privilege(login, attrelid, attnum, 'SELECT')
						AND CASE attrelid
							WHEN 'app.webhook_events'::regclass THEN attname NOT IN ('id', 'source_id', 'state', 'river_job_id')
							ELSE attname NOT IN ('id', 'receipt_id', 'resolved_at')
						END
					)
					OR (
						has_column_privilege(login, attrelid, attnum, 'UPDATE')
						AND CASE attrelid
							WHEN 'app.webhook_events'::regclass THEN attname NOT IN ('state', 'outcome', 'blocked_reason', 'completed_at', 'river_job_id')
							ELSE attname NOT IN ('resolution', 'resolved_by', 'resolved_at', 'evidence')
						END
					)
				)
		)`

	verifyReceiptsBodySQL = `rights AS (
		SELECT login FROM roles
		UNION ALL
		` + operatorAllowedRightsSQL + `
	)
	SELECT ` + guardTriggersSQL + `
		AND (
			SELECT count(*) = 2
			FROM pg_catalog.pg_class c
			WHERE c.oid IN ('app.webhook_events'::regclass, 'app.webhook_conflicts'::regclass)
				AND ` + tablecheck.RestrictedSQL + `
		)
		AND bool_and(` + receiptColumnGrantsSQL + `)
	FROM roles` + receiptColumnsClauseSQL

	// AppReceiptsDeniedSQL asserts that the _app role has no privileges on webhook receipt or conflict tables (for dedicated webhook receiver roles).
	AppReceiptsDeniedSQL = `NOT EXISTS (
		SELECT FROM (VALUES ('app.webhook_events'::regclass), ('app.webhook_conflicts'::regclass)) AS receipts(rel)
		WHERE has_any_column_privilege(` + appRoleSQL + `, rel, 'SELECT,INSERT,UPDATE,REFERENCES')
			OR has_table_privilege(` + appRoleSQL + `, rel, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
	)`

	// VerifySQL verifies guard triggers, table restrictions, and _app/_worker/_operator privileges on webhook receipt tables.
	VerifySQL          = `WITH roles(login, worker) AS (VALUES ` + workerRoleTupleSQL + `, ` + appRoleTupleSQL + `), ` + verifyReceiptsBodySQL
	verifyDedicatedSQL = `WITH roles(login, worker) AS (VALUES ` + workerRoleTupleSQL + `, ` + webhookRoleTupleSQL + `), ` + verifyReceiptsBodySQL

	// AccessSQL is a PostgreSQL boolean predicate checking runtime intake privileges for the current database role.
	AccessSQL = enqueue.InsertAccess + ` AND ` + guardTriggersSQL + ` AND (
		SELECT bool_and(` + receiptColumnGrantsSQL + `)
		FROM (VALUES (current_user, false)) AS roles(login, worker)` + receiptColumnsClauseSQL + `
	)`

	// WorkerAccessSQL is a PostgreSQL boolean predicate checking runtime worker privileges for the current database role.
	WorkerAccessSQL = guardTriggersSQL + ` AND (
		SELECT bool_and(` + receiptColumnGrantsSQL + `)
		FROM (VALUES (current_user, true)) AS roles(login, worker)` + receiptColumnsClauseSQL + `
	)`
)
