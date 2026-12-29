SELECT bool_and(scoped
    AND NOT has_table_privilege(login, attrelid, 'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
    AND NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')
    AND has_column_privilege(login, attrelid, attnum, 'SELECT') = CASE attrelid
        WHEN 'app.ticket_users'::regclass THEN NOT worker
        WHEN 'app.ticket_members'::regclass THEN attname IN ('tenant_id','user_id','active','can_export')
        WHEN 'app.tickets'::regclass THEN worker AND attname IN ('tenant_id','ticket_id','status','title')
        ELSE false END
    AND NOT has_column_privilege(login, attrelid, attnum, 'INSERT')
    AND has_column_privilege(login, attrelid, attnum, 'UPDATE') = CASE attrelid
        WHEN 'app.ticket_members'::regclass THEN attname = 'lock_anchor'
        ELSE false END)
AND (SELECT count(*) = 2 FROM pg_constraint WHERE conrelid = 'app.export_runs'::regclass
     AND convalidated AND conname IN ('ticket_export_member', 'ticket_export_input'))
FROM rights CROSS JOIN pg_catalog.pg_attribute
WHERE attrelid IN ('app.ticket_users'::regclass, 'app.ticket_members'::regclass, 'app.ticket_assignment_change'::regclass,
                   'app.tickets'::regclass)
AND attnum > 0 AND NOT attisdropped
