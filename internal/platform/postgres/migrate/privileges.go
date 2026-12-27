package migrate

import "example.com/backend/internal/platform/idempotency/schema"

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

const appOnlyTable = `AND c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relrowsecurity
        AND c.relowner = (current_database() || '_migrator')::regrole
        AND NOT EXISTS (SELECT FROM aclexplode(c.relacl)
            WHERE grantee <> c.relowner AND (grantee <> (current_database() || '_app')::regrole OR is_grantable))
        AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute, aclexplode(attacl)
            WHERE attrelid = c.oid AND (grantee <> (current_database() || '_app')::regrole OR is_grantable))`

const VerifyReceiptSQL = RuntimeRolesSQL + `
SELECT ` + schema.ReceiptShapeSQL + `
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.request_receipt'::regclass AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)')
AND (SELECT count(*) FROM pg_catalog.pg_index WHERE indrelid = 'app.request_receipt'::regclass AND indisunique) = 1
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.request_receipt'::regclass AND contype = 'c' AND convalidated AND conenforced
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    'CHECK (((http_status >= 200) AND (http_status <= 299)))',
    'CHECK ((comparison_version > 0))',
    $$CHECK ((idempotency_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((operation <> ''::text))$$,
    'CHECK ((response_version > 0))'
]
AND EXISTS (
    SELECT FROM pg_catalog.pg_class c WHERE c.oid = 'app.request_receipt'::regclass
` + appOnlyTable + `)
AND bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.request_receipt', 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.request_receipt', 'UPDATE,REFERENCES')
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.request_receipt', 'SELECT,INSERT')
        ELSE has_table_privilege(login, 'app.request_receipt', 'SELECT')
         AND has_table_privilege(login, 'app.request_receipt', 'INSERT') END)
FROM rights`

const VerifySessionsSQL = RuntimeRolesSQL + `
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_class c WHERE c.oid = 'app.identity_sessions'::regclass
` + appOnlyTable + `)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.identity_sessions'::regclass AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (cookie_hash)')
AND EXISTS (
    SELECT FROM pg_catalog.pg_index
    WHERE indrelid = 'app.identity_sessions'::regclass AND indisvalid AND indpred IS NULL
        AND indnkeyatts = 3 AND NOT indisunique
        AND pg_get_indexdef(indexrelid, 1, false) = 'issuer'
        AND pg_get_indexdef(indexrelid, 2, false) = 'client_id'
        AND pg_get_indexdef(indexrelid, 3, false) = 'sid')
AND (SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
        'cookie_hash bytea','account_id uuid','issuer text','client_id text','subject text','sid text',
        'idle_until timestamp with time zone','absolute_until timestamp with time zone'] AND bool_and(attnotnull)
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.identity_sessions'::regclass AND attnum > 0 AND NOT attisdropped)
AND bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.identity_sessions', 'TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.identity_sessions', 'REFERENCES')
    AND has_table_privilege(login, 'app.identity_sessions', 'DELETE') = (NOT worker)
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.identity_sessions', 'SELECT,INSERT,UPDATE')
        ELSE has_table_privilege(login, 'app.identity_sessions', 'SELECT')
         AND has_table_privilege(login, 'app.identity_sessions', 'INSERT')
         AND has_table_privilege(login, 'app.identity_sessions', 'UPDATE') END)
FROM rights`

const VerifyInboxSQL = RuntimeRolesSQL + `
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox'::regclass AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox_quarantine'::regclass AND contype = 'u' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'UNIQUE (logical_consumer, stream, stream_generation, stream_sequence)')
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.inbox_quarantine'::regclass AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (quarantine_id)')
AND EXISTS (
    SELECT FROM pg_catalog.pg_attribute
    JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.inbox'::regclass AND attname = 'applied_at' AND NOT attisdropped
        AND attnotnull AND atttypid = 'timestamptz'::regtype AND pg_get_expr(adbin, adrelid) = 'clock_timestamp()')
AND (SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
        'quarantine_id uuid','logical_consumer text','stream text','stream_generation text','stream_sequence bigint',
        'subject text','original_headers bytea','original_payload bytea','payload_sha256 text','event_id uuid',
        'failure_class text','failure_code text','first_seen_at timestamp with time zone',
        'last_seen_at timestamp with time zone','attempt_count bigint','recovery_deadline timestamp with time zone',
        'resolution_state text']
        AND bool_and(attnotnull = (attname NOT IN ('event_id','recovery_deadline'))
            AND pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM CASE attname
                WHEN 'quarantine_id' THEN 'gen_random_uuid()'
                WHEN 'first_seen_at' THEN 'clock_timestamp()'
                WHEN 'last_seen_at' THEN 'clock_timestamp()'
                WHEN 'attempt_count' THEN '1'
                WHEN 'resolution_state' THEN $$'investigating'::text$$
            END)
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.inbox_quarantine'::regclass AND attnum > 0 AND NOT attisdropped)
AND bool_or(worker) AND bool_and(scoped
    AND has_table_privilege(login, attrelid, 'SELECT') = worker
    AND has_table_privilege(login, attrelid, 'INSERT') = worker
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') =
        (worker AND attrelid = 'app.inbox_quarantine'::regclass
            AND attname IN ('last_seen_at','attempt_count','resolution_state')))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.inbox'::regclass, 'app.inbox_quarantine'::regclass)
AND attnum > 0 AND NOT attisdropped`
