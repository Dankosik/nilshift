SELECT (WITH expected AS (
    SELECT ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
        'amount_minor','currency','pay_by','status','last_error_code','decline_code','created_at','finalized_at'] AS readable,
        ARRAY['payment_id','tenant_id','principal_id','reservation_id','order_id',
            'amount_minor','currency','payment_token','pay_by'] ||
            CASE WHEN current_database()='paystripe' THEN ARRAY['stripe_account'] ELSE '{}'::text[] END AS writable,
        ARRAY['payment_token','status','dispatch_count','inquiry_count','uncertain_since',
            'poll_until','provider_name','provider_charge_id','decline_code','evidence_source',
            'outcome_event_id','last_error_code','river_job_id','finalized_at'] AS mutable
), cols AS (
    SELECT attrelid, attnum, attname FROM pg_catalog.pg_attribute
    WHERE attrelid='app.payments'::regclass AND attnum > 0 AND NOT attisdropped
)
SELECT ARRAY(SELECT attname::text FROM cols) @> (readable || writable || mutable)
    AND (SELECT bool_and(
        has_column_privilege(login,attrelid,attnum,'SELECT') = (worker OR attname = ANY(readable))
        AND has_column_privilege(login,attrelid,attnum,'INSERT') = (NOT worker AND attname = ANY(writable))
        AND has_column_privilege(login,attrelid,attnum,'UPDATE') = (worker AND attname = ANY(mutable))
        AND NOT has_column_privilege(login,attrelid,attnum,'REFERENCES')
        AND NOT has_table_privilege(login,attrelid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN'))
        FROM rights CROSS JOIN cols)
FROM expected)
AND has_table_privilege(current_database() || '_worker', 'app.payments', 'SELECT')
AND EXISTS (
    SELECT FROM pg_catalog.pg_attribute AS a
    JOIN pg_catalog.pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
    WHERE a.attrelid = 'app.payment_disputes'::regclass AND a.attname = 'opened_at'
      AND pg_get_expr(d.adbin, d.adrelid) = 'clock_timestamp()'
)
AND to_regclass('app.payments_open_idx') IS NOT NULL
AND to_regclass('app.payment_facts_tenant_reservation_idx') IS NOT NULL
