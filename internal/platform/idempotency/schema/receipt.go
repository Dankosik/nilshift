package schema

const ReceiptShapeSQL = `(
    SELECT array_agg(attname || ' ' || atttypid::regtype ORDER BY attnum) = ARRAY[
        'tenant_id uuid', 'principal_id uuid', 'operation text', 'idempotency_key uuid', 'comparison_version bigint',
        'intent jsonb', 'response_version bigint', 'http_status bigint', 'response jsonb', 'accepted_at timestamp with time zone']
        AND bool_and(attnotnull AND CASE WHEN attname = 'accepted_at'
            THEN pg_get_expr(adbin, adrelid) IS NOT DISTINCT FROM 'clock_timestamp()'
            ELSE NOT atthasdef END)
    FROM pg_catalog.pg_attribute
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid = attrelid AND adnum = attnum
    WHERE attrelid = 'app.request_receipt'::regclass AND attnum > 0 AND NOT attisdropped
) IS TRUE`

const ReceiptKeySQL = `EXISTS (
    SELECT FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.request_receipt'::regclass AND contype = 'p' AND convalidated AND NOT condeferrable
        AND pg_get_constraintdef(oid) = 'PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)')
AND (SELECT count(*) FROM pg_catalog.pg_index WHERE indrelid = 'app.request_receipt'::regclass AND indisunique) = 1`

const ReceiptConstraintsSQL = ReceiptKeySQL + `
AND ARRAY(
    SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
    WHERE conrelid = 'app.request_receipt'::regclass AND contype = 'c' AND convalidated AND conenforced
    ORDER BY pg_get_constraintdef(oid) COLLATE "C"
) = ARRAY[
    'CHECK (((http_status >= 200) AND (http_status <= 299)))',
    'CHECK ((comparison_version > 0))',
    $$CHECK ((idempotency_key <> '00000000-0000-0000-0000-000000000000'::uuid))$$,
    $$CHECK ((operation <> ''::text))$$,
    'CHECK ((response_version > 0))'
]`

const SaveRequiredColumnsSQL = `('app.request_receipt'::regclass, 'tenant_id', 'uuid'::regtype),
		('app.request_receipt'::regclass, 'principal_id', 'uuid'::regtype),
		('app.request_receipt'::regclass, 'operation', 'text'::regtype),
		('app.request_receipt'::regclass, 'idempotency_key', 'uuid'::regtype),
		('app.request_receipt'::regclass, 'comparison_version', 'bigint'::regtype),
		('app.request_receipt'::regclass, 'intent', 'jsonb'::regtype),
		('app.request_receipt'::regclass, 'response_version', 'bigint'::regtype),
		('app.request_receipt'::regclass, 'http_status', 'bigint'::regtype),
		('app.request_receipt'::regclass, 'response', 'jsonb'::regtype)`
