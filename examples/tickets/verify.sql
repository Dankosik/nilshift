SELECT bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = CASE attrelid
        WHEN 'app.ticket_users'::regclass THEN NOT worker
        WHEN 'app.ticket_members'::regclass THEN attname IN ('tenant_id','user_id','active','can_export')
            OR (NOT worker AND attname IN ('can_view','can_reassign','can_view_history'))
        WHEN 'app.tickets'::regclass THEN attname IN ('tenant_id','ticket_id')
            OR (worker AND attname IN ('status','title'))
            OR (NOT worker AND attname IN ('assignee_id','revision'))
        WHEN 'app.ticket_assignment_change'::regclass THEN NOT worker
        ELSE true END
    AND has_column_privilege(login, attrelid, attnum, 'INSERT') = CASE attrelid
        WHEN 'app.ticket_assignment_change'::regclass THEN NOT worker AND attname IN (
            'tenant_id','ticket_id','revision','actor_id','previous_assignee_id','new_assignee_id',
            'intermediary_peer','intermediary_client_id')
        ELSE false END
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = CASE attrelid
        WHEN 'app.ticket_members'::regclass THEN attname = 'lock_anchor'
        WHEN 'app.tickets'::regclass THEN NOT worker AND attname IN ('assignee_id','revision')
        ELSE false END)
AND (SELECT count(*) = 2 FROM pg_constraint WHERE conrelid = 'app.export_runs'::regclass
     AND convalidated AND conname IN ('ticket_export_member', 'ticket_export_input'))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.ticket_users'::regclass, 'app.ticket_members'::regclass, 'app.ticket_assignment_change'::regclass,
                   'app.tickets'::regclass)
AND attnum > 0 AND NOT attisdropped
