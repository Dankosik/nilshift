package schema

const VerifyRecoverySQL = `SELECT (` + VerifySQL + `) AND bool_and(
    NOT has_any_column_privilege(login,relation,'SELECT,INSERT,UPDATE,REFERENCES')
    AND NOT has_table_privilege(login,relation,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
    FROM (VALUES ((current_database() || '_app')::regrole),
                 ((current_database() || '_worker')::regrole)) AS roles(login)
    CROSS JOIN (VALUES ('app.webhook_actions'::regclass),
                       ('app.webhook_operators'::regclass)) AS tables(relation)`
