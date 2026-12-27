SELECT bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = CASE attrelid
        WHEN 'app.export_runs'::regclass THEN worker
        WHEN 'app.ticket_users'::regclass THEN NOT worker
        WHEN 'app.ticket_members'::regclass THEN attname IN ('tenant_id','user_id','active','can_export')
            OR (NOT worker AND attname IN ('can_view','can_reassign','can_view_history'))
        WHEN 'app.tickets'::regclass THEN attname IN ('tenant_id','ticket_id')
            OR (worker AND attname IN ('status','title'))
            OR (NOT worker AND attname IN ('assignee_id','revision'))
        WHEN 'app.ticket_assignment_change'::regclass THEN NOT worker
        ELSE true END
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = CASE attrelid
        WHEN 'app.ticket_exports'::regclass THEN NOT worker AND attname IN (
            'export_id','tenant_id','user_id','intent_version','format','filter_status','river_job_id')
        WHEN 'app.ticket_assignment_change'::regclass THEN NOT worker AND attname IN (
            'tenant_id','ticket_id','revision','actor_id','previous_assignee_id','new_assignee_id',
            'intermediary_peer','intermediary_client_id')
        ELSE false END
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = CASE attrelid
        WHEN 'app.ticket_members'::regclass THEN attname = 'lock_anchor'
        WHEN 'app.tickets'::regclass THEN NOT worker AND attname IN ('assignee_id','revision')
        WHEN 'app.export_runs'::regclass THEN worker AND attname IN (
            'status','generation','lease_until','snapshot_at','finalized_at','expires_at',
            'result_bytes','size_bytes','cleaned_at','failure_code')
        WHEN 'app.ticket_exports'::regclass THEN worker AND attname IN (
            'status','generation','lease_until','snapshot_at','finalized_at','expires_at',
            'result_bytes','size_bytes','cleaned_at','failure_code')
        ELSE false END)
AND to_regclass('app.ticket_exports_pending_idx') IS NOT NULL
AND to_regclass('app.ticket_exports_cleanup_idx') IS NOT NULL
AND EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid = 'app.export_runs'::regclass
            AND relkind = 'v' AND 'security_invoker=true' = ANY(reloptions))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.ticket_users'::regclass, 'app.ticket_members'::regclass, 'app.ticket_assignment_change'::regclass,
                   'app.tickets'::regclass, 'app.ticket_exports'::regclass, 'app.export_runs'::regclass)
AND attnum > 0 AND NOT attisdropped
