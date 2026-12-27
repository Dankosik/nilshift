package migrate

import (
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/versionsweep/schema"
)

const (
	verifyPrefix = migrate.RuntimeRolesSQL + ", cursor_table(id) AS (VALUES ('"
	verifyRights = "'::regclass))" + scanRights + " AND EXISTS (SELECT FROM "
	verifySuffix = " WHERE singleton AND revision>=0)"

	VerifyVersionScanSQL    = verifyPrefix + schema.StandardTable + verifyRights + schema.StandardTable + verifySuffix
	VerifyAttachmentScanSQL = verifyPrefix + schema.AttachmentTable + verifyRights + schema.AttachmentTable + verifySuffix
)

const scanRights = `
SELECT bool_or(worker) AND bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'INSERT,REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = worker
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = (worker AND attname IN (
        'revision','deleting','key_marker','version_marker','completed_at')))
FROM rights CROSS JOIN cursor_table CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid = id AND attnum > 0 AND NOT attisdropped
HAVING count(DISTINCT attnum)=6`
