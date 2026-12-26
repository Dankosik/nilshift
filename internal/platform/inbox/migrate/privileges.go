package inboxmigrate

import "example.com/backend/internal/platform/postgres/migrate"

const VerifyInboxSQL = migrate.RuntimeRolesSQL + `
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
