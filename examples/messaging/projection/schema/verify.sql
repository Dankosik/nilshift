SELECT has_table_privilege('projection_worker', 'app.projection', 'INSERT')
AND has_table_privilege('projection_worker', 'app.projection', 'SELECT')
AND has_column_privilege('projection_worker', 'app.projection', 'revision', 'UPDATE')
AND has_column_privilege('projection_worker', 'app.projection', 'quantity', 'UPDATE')
AND NOT has_column_privilege('projection_worker', 'app.projection', 'product_id', 'UPDATE')
AND has_table_privilege('projection_worker', 'app.pending_event', 'SELECT')
AND has_table_privilege('projection_worker', 'app.projection_changes', 'SELECT')
AND NOT has_table_privilege('projection_worker', 'app.projection_changes', 'DELETE,TRUNCATE')
AND (SELECT bool_and(
        has_column_privilege('projection_worker', attrelid, attnum, 'INSERT') =
            (attname IN ('logical_consumer','event_id','entity','revision','delivery'))
        AND has_column_privilege('projection_worker', attrelid, attnum, 'UPDATE') =
            (attname IN ('status','continuation_id','publication_job_id','publication_binding')))
     FROM pg_catalog.pg_attribute
     WHERE attrelid='app.projection_changes'::regclass AND attnum > 0 AND NOT attisdropped)
AND has_column_privilege('projection_worker', 'app.inbox_conflict_repair', 'quarantine_id', 'INSERT')
AND has_column_privilege('projection_worker', 'app.inbox_conflict_repair', 'approved_by', 'INSERT')
AND has_column_privilege('projection_worker', 'app.inbox_conflict_repair', 'evidence', 'INSERT')
AND NOT has_any_column_privilege('projection_worker', 'app.inbox_conflict_repair', 'UPDATE')
AND NOT has_table_privilege('projection_worker', 'app.inbox_conflict_repair', 'DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_index
            WHERE indexrelid='app.projection_changes_pending'::regclass
              AND indrelid='app.projection_changes'::regclass AND indisvalid AND indisready)
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.projection_changes'::regclass AND contype='p'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, event_id)')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
            WHERE conrelid='app.projection_changes'::regclass AND contype='u'
              AND convalidated AND NOT condeferrable
              AND pg_get_constraintdef(oid)='UNIQUE (logical_consumer, entity, revision)');
