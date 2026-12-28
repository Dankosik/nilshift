package jobsmigrate

import "example.com/backend/internal/platform/jobs/privileges"

const VerifyWorkerOnlySQL = "WITH profile(app_enqueue) AS (VALUES (false))" + verifyPrivileges

const VerifyWorkerWithAppEnqueueSQL = "WITH profile(app_enqueue) AS (VALUES (true))" + verifyPrivileges

const verifyPrivileges = `,
roles AS (
    SELECT (current_database() || '_worker')::regrole AS login, true AS worker, true AS enqueue
    UNION ALL
    SELECT to_regrole(current_database() || '_app'), false, app_enqueue FROM profile
)
` + privileges.VerifyRolesSQL
