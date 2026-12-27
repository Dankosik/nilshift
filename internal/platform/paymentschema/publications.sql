SELECT has_table_privilege(current_database() || '_worker', 'app.payment_publications', 'SELECT')
   AND has_table_privilege(current_database() || '_worker', 'app.payment_publications', 'INSERT')
   AND NOT has_any_column_privilege(current_database() || '_worker', 'app.payment_publications', 'UPDATE')
   AND NOT has_table_privilege(current_database() || '_worker', 'app.payment_publications', 'DELETE,TRUNCATE')
   AND NOT has_any_column_privilege(current_database() || '_app', 'app.payment_publications', 'SELECT,INSERT,UPDATE')
   AND NOT has_table_privilege(current_database() || '_app', 'app.payment_publications', 'DELETE,TRUNCATE')
   AND (SELECT count(*) = 3 AND bool_and(convalidated)
        FROM pg_catalog.pg_constraint
        WHERE conrelid='app.payment_publications'::regclass
          AND ((contype='p' AND conkey=ARRAY[1]::smallint[])
            OR (contype='u' AND conkey=ARRAY[2]::smallint[])
            OR (contype='f' AND conkey=ARRAY[1]::smallint[] AND confrelid='app.payment_facts'::regclass)))
