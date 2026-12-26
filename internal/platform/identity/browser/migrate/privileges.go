package browsermigrate

import "example.com/backend/internal/platform/postgres/migrate"

const VerifySessionsSQL = migrate.RuntimeRolesSQL + `
SELECT bool_or(NOT worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, 'app.identity_sessions', 'TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege(login, 'app.identity_sessions', 'REFERENCES')
    AND has_table_privilege(login, 'app.identity_sessions', 'DELETE') = (NOT worker)
    AND CASE WHEN worker THEN NOT has_any_column_privilege(login, 'app.identity_sessions', 'SELECT,INSERT,UPDATE')
        ELSE has_table_privilege(login, 'app.identity_sessions', 'SELECT')
         AND has_table_privilege(login, 'app.identity_sessions', 'INSERT')
         AND has_table_privilege(login, 'app.identity_sessions', 'UPDATE') END)
FROM rights`
