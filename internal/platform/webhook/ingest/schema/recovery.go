package schema

const (
	recoveryPrefix = `SELECT bool_and(
    NOT has_any_column_privilege(login,relation,'SELECT,INSERT,UPDATE,REFERENCES')
    AND NOT has_table_privilege(login,relation,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
    FROM (VALUES ((current_database() || '_app')::regrole),
                 ((current_database() || '_worker')::regrole)`
	recoverySuffix = `) AS roles(login)
    CROSS JOIN (VALUES ('app.webhook_actions'::regclass),
                       ('app.webhook_operators'::regclass)) AS tables(relation)`

	// VerifyRecoverySQL verifies VerifySQL plus that _app and _worker roles have no access to operator recovery tables.
	VerifyRecoverySQL = `SELECT (` + VerifySQL + `) AND (` + recoveryPrefix + recoverySuffix + `)`
	// VerifyDedicatedRecoverySQL verifies dedicated _webhook receiver privileges, denies _app access to receipts, and restricts operator recovery tables from all runtime roles.
	VerifyDedicatedRecoverySQL = `SELECT (` + verifyDedicated + `) AND ` + AppReceiptsDeniedSQL +
		` AND (` + recoveryPrefix + `, ((current_database() || '_webhook')::regrole)` + recoverySuffix + `)`
)
