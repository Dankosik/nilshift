package migrate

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

const VerifyReceiptSQL = RuntimeRolesSQL + `
SELECT bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.request_receipt', 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.request_receipt', 'UPDATE,REFERENCES')
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.request_receipt', 'SELECT,INSERT')
        ELSE has_table_privilege(login, 'app.request_receipt', 'SELECT')
         AND has_table_privilege(login, 'app.request_receipt', 'INSERT') END)
FROM rights`

const VerifySessionsSQL = RuntimeRolesSQL + `
SELECT bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.identity_sessions', 'TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.identity_sessions', 'REFERENCES')
    AND has_table_privilege(login, 'app.identity_sessions', 'DELETE') = (NOT worker)
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.identity_sessions', 'SELECT,INSERT,UPDATE')
        ELSE has_table_privilege(login, 'app.identity_sessions', 'SELECT')
         AND has_table_privilege(login, 'app.identity_sessions', 'INSERT')
         AND has_table_privilege(login, 'app.identity_sessions', 'UPDATE') END)
FROM rights`

const VerifyInboxSQL = RuntimeRolesSQL + `
SELECT bool_or(worker) AND bool_and(scoped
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
