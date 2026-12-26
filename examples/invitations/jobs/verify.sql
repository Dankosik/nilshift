SELECT to_regclass('app.mail_deliveries') IS NOT NULL
AND has_any_column_privilege('invitations_app', 'app.mail_deliveries', 'INSERT')
AND NOT has_table_privilege('invitations_app', 'app.mail_deliveries', 'SELECT,DELETE,TRUNCATE')
AND NOT has_any_column_privilege('invitations_app', 'app.mail_deliveries', 'UPDATE')
AND has_table_privilege('invitations_worker', 'app.mail_deliveries', 'SELECT')
AND has_any_column_privilege('invitations_worker', 'app.mail_deliveries', 'UPDATE')
AND NOT has_table_privilege('invitations_worker', 'app.mail_deliveries', 'DELETE,TRUNCATE')
AND has_table_privilege('invitations_worker', 'app.invitation_mail_source', 'SELECT')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitations', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitation_mail_source', 'INSERT,UPDATE')
AND NOT has_table_privilege('invitations_worker', 'app.invitation_mail_source', 'DELETE')
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum)
        = ARRAY['id uuid', 'team_id uuid', 'created_by uuid', 'access_revoked boolean']
    FROM pg_catalog.pg_attribute
    WHERE attrelid = 'app.invitation_resend_source'::regclass AND attnum > 0 AND NOT attisdropped
)
AND has_table_privilege('invitations_app', 'app.invitation_resend_source', 'SELECT')
AND NOT has_any_column_privilege('invitations_app', 'app.invitation_resend_source', 'INSERT,UPDATE')
AND NOT has_table_privilege('invitations_app', 'app.invitation_resend_source', 'DELETE')
AND (
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum)
        = ARRAY['invitation_id uuid', 'requested_at timestamp with time zone']
        AND bool_and(attnotnull AND EXISTS (
            SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid = attrelid AND conkey = ARRAY[attnum]
                AND contype = 'n' AND conenforced AND convalidated
        ) AND CASE attname
            WHEN 'requested_at' THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
            ELSE NOT atthasdef
        END)
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.invitation_resends'::regclass AND attnum > 0 AND NOT attisdropped
)
AND EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.invitation_resends'::regclass AND contype = 'p'
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (invitation_id)'
)
AND has_table_privilege('invitations_app', 'app.invitation_resends', 'SELECT')
AND has_table_privilege('invitations_app', 'app.invitation_resends', 'INSERT')
AND has_column_privilege('invitations_app', 'app.invitation_resends', 'requested_at', 'UPDATE')
AND NOT has_column_privilege('invitations_app', 'app.invitation_resends', 'invitation_id', 'UPDATE')
AND NOT has_table_privilege('invitations_app', 'app.invitation_resends', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitation_resends', 'SELECT,INSERT,UPDATE')
AND NOT has_any_column_privilege('invitations_worker', 'app.invitation_resend_source', 'SELECT,INSERT,UPDATE')
