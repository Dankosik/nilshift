SELECT has_table_privilege('snapshots_worker', 'app.projection', 'INSERT')
AND has_table_privilege('snapshots_worker', 'app.projection', 'SELECT')
AND has_column_privilege('snapshots_worker', 'app.projection', 'revision', 'UPDATE')
AND has_column_privilege('snapshots_worker', 'app.projection', 'quantity', 'UPDATE')
AND NOT has_column_privilege('snapshots_worker', 'app.projection', 'product_id', 'UPDATE')
AND has_column_privilege('snapshots_worker','app.projection','payload_sha256','UPDATE')
AND NOT has_table_privilege('snapshots_worker','app.projection','DELETE,TRUNCATE')
AND EXISTS (SELECT FROM pg_catalog.pg_constraint
 WHERE conrelid='app.projection'::regclass AND contype='p' AND convalidated AND NOT condeferrable
 AND pg_get_constraintdef(oid)='PRIMARY KEY (logical_consumer, entity)');
