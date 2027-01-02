package schema

const (
	recoveryDeniedSelectSQL = `SELECT bool_and(
		NOT has_any_column_privilege(login, relation, 'SELECT,INSERT,UPDATE,REFERENCES')
		AND NOT has_table_privilege(login, relation, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
	)
	FROM (VALUES `

	recoveryDeniedTablesSQL = `) AS roles(login)
	CROSS JOIN (VALUES
		('app.webhook_actions'::regclass),
		('app.webhook_operators'::regclass)
	) AS tables(relation)`

	// VerifyRecoverySQL verifies VerifySQL plus that _app and _worker roles have no access to operator recovery tables.
	VerifyRecoverySQL = `SELECT (` + VerifySQL + `) AND (` +
		recoveryDeniedSelectSQL + `(` + appRoleSQL + `), (` + workerRoleSQL + `)` + recoveryDeniedTablesSQL + `)`

	// VerifyDedicatedRecoverySQL verifies dedicated _webhook receiver privileges, denies _app access to receipts, and restricts operator recovery tables from all runtime roles.
	VerifyDedicatedRecoverySQL = `SELECT (` + verifyDedicatedSQL + `) AND ` + AppReceiptsDeniedSQL + ` AND (` +
		recoveryDeniedSelectSQL + `(` + appRoleSQL + `), (` + workerRoleSQL + `), (` + webhookRoleSQL + `)` + recoveryDeniedTablesSQL + `)`
)
