SELECT (SELECT count(*) = 13 AND bool_and(has_column_privilege(current_database() || '_app', 'app.payments', a.attname, 'SELECT'))
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
          AND a.attname = ANY(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
              'amount_minor','currency','pay_by','status','last_error_code','decline_code','created_at','finalized_at']))
AND NOT (SELECT bool_or(has_column_privilege(current_database() || '_app', 'app.payments', col, 'SELECT'))
        FROM unnest(ARRAY['payment_token','provider_name','provider_charge_id']) AS col)
AND (SELECT count(*) = 9 AND bool_and(has_column_privilege(current_database() || '_app', 'app.payments', a.attname, 'INSERT'))
        FROM pg_catalog.pg_attribute a
        WHERE a.attrelid = 'app.payments'::regclass AND NOT a.attisdropped
          AND a.attname = ANY(ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
              'amount_minor','currency','payment_token','pay_by']))
AND NOT has_any_column_privilege(current_database() || '_app', 'app.payments', 'UPDATE')
AND NOT has_column_privilege(current_database() || '_app', 'app.payments', 'poll_until', 'SELECT,INSERT')
AND NOT has_table_privilege(current_database() || '_app', 'app.payments', 'DELETE,TRUNCATE')
AND has_table_privilege(current_database() || '_worker', 'app.payments', 'SELECT')
AND (SELECT bool_and(has_column_privilege(current_database() || '_worker', 'app.payments', col, 'UPDATE'))
        FROM unnest(ARRAY['payment_token','status','dispatch_count','inquiry_count','uncertain_since',
            'poll_until','provider_name','provider_charge_id','decline_code','evidence_source',
            'outcome_event_id','last_error_code','river_job_id','finalized_at']) AS col)
AND NOT has_any_column_privilege(current_database() || '_worker', 'app.payments', 'INSERT')
AND NOT has_table_privilege(current_database() || '_worker', 'app.payments', 'DELETE,TRUNCATE')
AND has_table_privilege(current_database() || '_worker', 'app.payment_facts', 'SELECT')
AND has_table_privilege(current_database() || '_worker', 'app.payment_facts', 'INSERT')
AND NOT has_any_column_privilege(current_database() || '_worker', 'app.payment_facts', 'UPDATE')
AND NOT has_table_privilege(current_database() || '_worker', 'app.payment_facts', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege(current_database() || '_app', 'app.payment_facts', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege(current_database() || '_app', 'app.payment_facts', 'DELETE,TRUNCATE')
AND has_table_privilege(current_database() || '_worker', 'app.payment_disputes', 'SELECT')
AND EXISTS (
    SELECT FROM pg_catalog.pg_attribute AS a
    JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = 'app.payment_disputes'::regclass AND a.attname = 'opened_at'
      AND pg_get_expr(d.adbin, d.adrelid) = 'clock_timestamp()'
)
AND has_table_privilege(current_database() || '_worker', 'app.payment_disputes', 'INSERT')
AND NOT has_any_column_privilege(current_database() || '_worker', 'app.payment_disputes', 'UPDATE')
AND NOT has_table_privilege(current_database() || '_worker', 'app.payment_disputes', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege(current_database() || '_app', 'app.payment_disputes', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege(current_database() || '_app', 'app.payment_disputes', 'DELETE,TRUNCATE')
AND has_table_privilege(current_database() || '_worker', 'app.settlement_mode', 'SELECT')
AND NOT has_any_column_privilege(current_database() || '_worker', 'app.settlement_mode', 'INSERT,UPDATE')
AND NOT has_table_privilege(current_database() || '_worker', 'app.settlement_mode', 'DELETE,TRUNCATE')
AND NOT has_any_column_privilege(current_database() || '_app', 'app.settlement_mode', 'SELECT,INSERT,UPDATE')
AND NOT has_table_privilege(current_database() || '_app', 'app.settlement_mode', 'DELETE,TRUNCATE')
AND EXISTS (
    SELECT FROM pg_catalog.pg_index AS i
    WHERE i.indrelid = 'app.payments'::regclass
      AND i.indexrelid = to_regclass('app.payments_reservation_unique_idx')
      AND i.indisunique
      AND i.indisvalid
      AND i.indimmediate
      AND i.indpred IS NULL
      AND i.indnkeyatts = 2
      AND pg_get_indexdef(i.indexrelid, 1, false) = 'tenant_id'
      AND pg_get_indexdef(i.indexrelid, 2, false) = 'reservation_id'
)
AND to_regclass('app.payments_open_idx') IS NOT NULL
AND to_regclass('app.payment_facts_tenant_reservation_idx') IS NOT NULL
