SELECT has_table_privilege('attachments_app', 'app.request_receipt', 'SELECT')
AND has_table_privilege('attachments_app', 'app.request_receipt', 'INSERT')
AND has_column_privilege('attachments_app', 'app.account', 'lock_anchor', 'UPDATE')
AND has_column_privilege('attachments_app', 'app.ticket_member', 'lock_anchor', 'UPDATE')
AND has_table_privilege('attachments_app', 'app.attachment_upload', 'SELECT')
AND NOT has_table_privilege('attachments_app', 'app.attachment_upload', 'DELETE,TRUNCATE')
AND NOT has_table_privilege('attachments_worker', 'app.attachment_upload', 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
AND NOT has_any_column_privilege('attachments_worker', 'app.attachment_upload', 'REFERENCES')
AND to_regclass('app.cleanup_due') IS NOT NULL
AND has_table_privilege('attachments_worker', 'app.file_cleanup', 'SELECT')
AND has_column_privilege('attachments_worker', 'app.file_cleanup', 'next_cleanup_at', 'UPDATE')
AND NOT has_column_privilege('attachments_worker', 'app.file_cleanup', 'object_key', 'UPDATE')
AND NOT has_table_privilege('attachments_worker', 'app.file_cleanup', 'DELETE,INSERT')
AND EXISTS (
    SELECT FROM pg_catalog.pg_trigger
    WHERE tgrelid = 'app.attachment_upload'::regclass AND tgname = 'upload_transition' AND tgenabled = 'O'
)
AND (
    SELECT bool_and(
        has_column_privilege('attachments_app', attrelid, attnum, 'INSERT') =
        (attname IN ('tenant_id', 'upload_id', 'ticket_id', 'created_by', 'object_key',
                     'expected_size', 'expected_sha256', 'display_name', 'created_at', 'expires_at'))
        AND has_column_privilege('attachments_app', attrelid, attnum, 'UPDATE') =
        (attname IN ('state', 'confirmed_at'))
        AND NOT has_column_privilege('attachments_worker', attrelid, attnum, 'INSERT')
        AND has_column_privilege('attachments_worker', attrelid, attnum, 'UPDATE') = (attname IN ('state', 'next_cleanup_at'))
        AND has_column_privilege('attachments_worker', attrelid, attnum, 'SELECT') =
            (attname IN ('upload_id', 'expires_at', 'state', 'object_key', 'next_cleanup_at'))
    )
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.attachment_upload'::regclass AND attnum > 0 AND NOT attisdropped
);
