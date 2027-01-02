package migrate

import (
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/internal/tablecheck"
)

// RuntimeRolesSQL is a SQL CTE prefix defining the rights relation for the
// current database's _app and _worker roles and their schema-scoping status.
const RuntimeRolesSQL = `WITH roles AS (
    SELECT to_regrole(current_database() || '_app') AS login, false AS worker
    UNION ALL SELECT to_regrole(current_database() || '_worker'), true
), rights AS (
    SELECT login, worker, has_schema_privilege(login, 'app', 'USAGE')
        AND NOT has_schema_privilege(login, 'app', 'CREATE')
        AND NOT has_schema_privilege(login, 'migrations', 'USAGE,CREATE') AS scoped
    FROM roles WHERE login IS NOT NULL
)
`

// ValidatedNotNullSQL is a SQL predicate verifying that the current
// pg_attribute column has a validated, enforced NOT NULL constraint.
const ValidatedNotNullSQL = tablecheck.ValidatedNotNullSQL

// Receipts returns a postcondition Check verifying app.request_receipt schema,
// constraints, and least-privilege grants for the app role.
func Receipts() Check {
	return Check{Name: "receipts", Requires: "app", SQL: verifyReceiptSQL}
}

// Sessions returns a postcondition Check verifying app.identity_sessions and
// app.identity_session_revocations schema, indexes, and grants for the app role.
func Sessions() Check {
	return Check{Name: "sessions", Requires: "app", SQL: verifySessionsSQL}
}

// Inbox returns a postcondition Check verifying app.inbox and
// app.inbox_quarantine schema, defaults, and grants for the worker role.
func Inbox() Check {
	return Check{Name: "inbox", Requires: "worker", SQL: verifyInboxSQL}
}

const verifyReceiptSQL = RuntimeRolesSQL + `
SELECT ` + idempotency.ReceiptShapeSQL + `
AND ` + idempotency.ReceiptConstraintsSQL + `
AND EXISTS (
    SELECT FROM pg_catalog.pg_class c
    WHERE c.oid = 'app.request_receipt'::regclass
        AND ` + tablecheck.RestrictedSQL + `
)
AND bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.request_receipt', 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.request_receipt', 'UPDATE,REFERENCES')
    AND CASE WHEN worker
        THEN NOT has_any_column_privilege(login, 'app.request_receipt', 'SELECT,INSERT')
        ELSE has_table_privilege(login, 'app.request_receipt', 'SELECT')
         AND has_table_privilege(login, 'app.request_receipt', 'INSERT')
    END)
FROM rights`

const sessionColumnSQL = tablecheck.WritableColumnSQL + `
    AND ` + ValidatedNotNullSQL + `
    AND (atttypid <> 'timestamptz'::regtype OR atttypmod IN (-1, 6))`

const sessionsTablesRestrictedSQL = `(
    SELECT count(*) = 2
    FROM pg_catalog.pg_class c
    WHERE c.oid IN ('app.identity_sessions'::regclass, 'app.identity_session_revocations'::regclass)
        AND ` + tablecheck.RestrictedSQL + `
)`

const sessionRevocationsSchemaSQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.identity_session_revocations'::regclass
        AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (issuer, client_id, sid)'
)
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attname COLLATE "C") = ARRAY[
        'client_id text',
        'expires_at timestamp with time zone',
        'issuer text',
        'sid text'
    ]
    AND bool_and(` + sessionColumnSQL + `)
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.identity_session_revocations'::regclass
        AND attnum > 0 AND NOT attisdropped AND attnotnull
)`

const sessionsSchemaSQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.identity_sessions'::regclass
        AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (cookie_hash)'
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_index
    WHERE indrelid = 'app.identity_sessions'::regclass
        AND indisvalid AND indpred IS NULL AND indnkeyatts = 3 AND NOT indisunique
        AND pg_get_indexdef(indexrelid, 1, false) = 'issuer'
        AND pg_get_indexdef(indexrelid, 2, false) = 'client_id'
        AND pg_get_indexdef(indexrelid, 3, false) = 'sid'
)
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attname COLLATE "C") = ARRAY[
        'absolute_until timestamp with time zone',
        'account_id uuid',
        'client_id text',
        'cookie_hash bytea',
        'idle_until timestamp with time zone',
        'issuer text',
        'sid text',
        'subject text'
    ]
    AND bool_and(` + sessionColumnSQL + `)
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.identity_sessions'::regclass
        AND attnum > 0 AND NOT attisdropped AND attnotnull
)`

const sessionsGrantsSQL = `bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, relation, 'TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, relation, 'REFERENCES')
    AND has_table_privilege(login, relation, 'DELETE') = (NOT worker)
    AND CASE WHEN worker
        THEN NOT has_any_column_privilege(login, relation, 'SELECT,INSERT,UPDATE')
        ELSE has_table_privilege(login, relation, 'SELECT')
         AND has_table_privilege(login, relation, 'INSERT')
         AND has_table_privilege(login, relation, 'UPDATE')
    END)
FROM rights
CROSS JOIN (VALUES ('app.identity_sessions'), ('app.identity_session_revocations')) AS tables(relation)`

const verifySessionsSQL = RuntimeRolesSQL + `
SELECT ` + sessionsTablesRestrictedSQL + `
AND ` + sessionRevocationsSchemaSQL + `
AND ` + sessionsSchemaSQL + `
AND ` + sessionsGrantsSQL

const workerTableSQL = tablecheck.OwnedSQL + `
    AND NOT EXISTS (
        SELECT FROM aclexplode(c.relacl)
        WHERE grantee <> c.relowner
            AND (grantee <> (current_database() || '_worker')::regrole OR is_grantable)
    )
    AND NOT EXISTS (
        SELECT FROM pg_catalog.pg_attribute, aclexplode(attacl)
        WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped
            AND (grantee = 0 OR is_grantable
                OR (grantee <> (current_database() || '_worker')::regrole AND privilege_type <> 'SELECT'))
    )`

const inboxTablesRestrictedSQL = `(
    SELECT count(*) = 2
    FROM pg_catalog.pg_class c
    WHERE c.oid IN ('app.inbox'::regclass, 'app.inbox_quarantine'::regclass)
        AND ` + workerTableSQL + `
)`

const inboxSchemaSQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox'::regclass
        AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (logical_consumer, event_id)'
)
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attname COLLATE "C") = ARRAY[
        'applied_at timestamp with time zone',
        'entity_id text',
        'event_id uuid',
        'logical_consumer text',
        'payload_sha256 text',
        'stream text',
        'stream_generation text',
        'stream_sequence bigint',
        'subject text'
    ]
    AND bool_and(` + tablecheck.WritableColumnSQL + ` AND ` + ValidatedNotNullSQL + `)
    AND bool_and(pg_get_expr(adbin, adrelid) = 'clock_timestamp()') FILTER (WHERE attname = 'applied_at')
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.inbox'::regclass
        AND attnum > 0 AND NOT attisdropped AND attnotnull
)`

const inboxQuarantineSchemaSQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox_quarantine'::regclass
        AND contype = 'u' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)'
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox_quarantine'::regclass
        AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (quarantine_id)'
)
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attname COLLATE "C") = ARRAY[
        'event_id uuid',
        'failure_code text',
        'first_seen_at timestamp with time zone',
        'logical_consumer text',
        'original_payload bytea',
        'payload_sha256 text',
        'quarantine_id uuid',
        'resolution_state text',
        'stream text',
        'stream_generation text',
        'stream_sequence bigint',
        'subject text',
        'traceparent text'
    ]
    AND bool_and(
        ` + tablecheck.WritableColumnSQL + `
        AND attnotnull = (attname NOT IN ('event_id', 'traceparent'))
        AND (NOT attnotnull OR ` + ValidatedNotNullSQL + `)
        AND pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM CASE attname
            WHEN 'quarantine_id' THEN 'gen_random_uuid()'
            WHEN 'first_seen_at' THEN 'clock_timestamp()'
            WHEN 'resolution_state' THEN $$'investigating'::text$$
        END
    )
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.inbox_quarantine'::regclass
        AND attnum > 0 AND NOT attisdropped
        AND (attnotnull OR attname IN ('event_id', 'traceparent'))
)`

const inboxGrantsSQL = `bool_or(worker) AND bool_and(scoped
    AND has_table_privilege(login, attrelid, 'SELECT') = worker
    AND has_table_privilege(login, attrelid, 'INSERT') = worker
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = (
        worker AND attrelid = 'app.inbox_quarantine'::regclass AND attname = 'resolution_state'
    ))
FROM rights
CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.inbox'::regclass, 'app.inbox_quarantine'::regclass)
    AND attnum > 0 AND NOT attisdropped`

const verifyInboxSQL = RuntimeRolesSQL + `
SELECT ` + inboxTablesRestrictedSQL + `
AND ` + inboxSchemaSQL + `
AND ` + inboxQuarantineSchemaSQL + `
AND ` + inboxGrantsSQL
