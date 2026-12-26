SELECT bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = CASE attrelid
        WHEN 'app.ticket_users'::regclass THEN NOT worker
        WHEN 'app.ticket_members'::regclass THEN attname <> 'lock_anchor'
        WHEN 'app.tickets'::regclass THEN worker
        ELSE true END
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') =
        (NOT worker AND attrelid = 'app.ticket_exports'::regclass AND attname IN (
            'export_id','tenant_id','user_id','intent_version','format','filter_status','river_job_id'))
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = CASE attrelid
        WHEN 'app.ticket_members'::regclass THEN attname = 'lock_anchor'
        WHEN 'app.ticket_exports'::regclass THEN worker AND attname IN (
            'status','generation','lease_until','snapshot_at','finalized_at','expires_at',
            'result_bytes','size_bytes','cleaned_at','failure_code')
        ELSE false END)
AND to_regclass('app.ticket_exports_pending_idx') IS NOT NULL
AND to_regclass('app.ticket_exports_cleanup_idx') IS NOT NULL
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.ticket_users'::regclass, 'app.ticket_members'::regclass,
                   'app.tickets'::regclass, 'app.ticket_exports'::regclass)
AND attnum > 0 AND NOT attisdropped
