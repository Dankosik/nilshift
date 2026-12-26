SELECT bool_and(
    has_table_privilege('invitations_worker', attrelid, 'SELECT')
    AND has_column_privilege('invitations_worker', attrelid, attnum, 'INSERT')
        = (attname NOT IN ('authorized_at', 'hold_reason'))
    AND has_column_privilege('invitations_worker', attrelid, attnum, 'UPDATE')
        = (attname = 'hold_reason')
    AND NOT has_table_privilege('invitations_worker', attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_any_column_privilege('invitations_app', attrelid, 'SELECT,INSERT,UPDATE')
    AND NOT has_table_privilege('invitations_app', attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
)
FROM pg_catalog.pg_attribute
WHERE attrelid IN (
    'app.resend_attempts'::regclass, 'app.resend_bindings'::regclass, 'app.mail_delivered'::regclass
)
AND attnum > 0 AND NOT attisdropped
