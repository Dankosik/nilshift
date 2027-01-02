SELECT has_column_privilege('fulfillment_app', 'app.holds', 'id', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'sku', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'quantity', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'status', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'release_count', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'released_at', 'SELECT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'id', 'INSERT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'sku', 'INSERT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'quantity', 'INSERT')
    AND NOT has_column_privilege('fulfillment_app', 'app.holds', 'status', 'INSERT')
    AND NOT has_column_privilege('fulfillment_app', 'app.holds', 'release_count', 'INSERT')
    AND NOT has_column_privilege('fulfillment_app', 'app.holds', 'released_at', 'INSERT')
    AND has_column_privilege('fulfillment_app', 'app.holds', 'status', 'UPDATE')
    AND NOT has_column_privilege('fulfillment_app', 'app.holds', 'release_count', 'UPDATE')
    AND NOT has_column_privilege('fulfillment_app', 'app.holds', 'released_at', 'UPDATE')
    AND NOT has_table_privilege('fulfillment_app', 'app.holds', 'DELETE,TRUNCATE')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'id', 'SELECT')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'status', 'SELECT')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'release_count', 'SELECT')
    AND NOT has_column_privilege('fulfillment_worker', 'app.holds', 'sku', 'SELECT')
    AND NOT has_column_privilege('fulfillment_worker', 'app.holds', 'quantity', 'SELECT')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'status', 'UPDATE')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'release_count', 'UPDATE')
    AND has_column_privilege('fulfillment_worker', 'app.holds', 'released_at', 'UPDATE')
    AND NOT has_table_privilege('fulfillment_worker', 'app.holds', 'INSERT,DELETE,TRUNCATE')
    AND EXISTS (
        SELECT 1
        FROM pg_catalog.pg_trigger
        WHERE tgrelid = 'app.river_job'::regclass
            AND tgname = 'job_attempt_guard'
            AND tgenabled IN ('O', 'A')
    );
