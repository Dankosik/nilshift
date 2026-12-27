package migrate

const (
	VerifyVersionScanSQL    = RuntimeRolesSQL + ", cursor_table(id) AS (VALUES ('app.version_scan'::regclass))" + scanRights + " AND EXISTS (SELECT FROM app.version_scan WHERE singleton AND revision>=0)"
	VerifyAttachmentScanSQL = RuntimeRolesSQL + ", cursor_table(id) AS (VALUES ('app.attachment_scan'::regclass))" + scanRights + " AND EXISTS (SELECT FROM app.attachment_scan WHERE singleton AND revision>=0)"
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
