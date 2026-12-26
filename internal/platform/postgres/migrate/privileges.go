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
