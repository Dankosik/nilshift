package mailmigrate

// VerifySchemaSQL is a PostgreSQL verification query asserting the required
// columns, types, defaults, NOT NULL constraints, unique indexes, and CHECK
// invariants of app.mail_deliveries.
const VerifySchemaSQL = `WITH required(col,typ,mandatory,def) AS (VALUES
    ('delivery_id','uuid',true,NULL),
    ('delivery_key','text',true,NULL),
    ('source_kind','text',true,NULL),
    ('source_id','uuid',true,NULL),
    ('template_name','text',true,NULL),
    ('template_version','bigint',true,NULL),
    ('send_by','timestamptz',true,NULL),
    ('status','text',true,$$'pending'::text$$),
    ('provider_name','text',false,NULL),
    ('provider_message_id','text',false,NULL),
    ('attempt_count','bigint',true,'0'),
    ('last_error_code','text',false,NULL),
    ('river_job_id','bigint',false,NULL),
    ('created_at','timestamptz',true,'now()'),
    ('finalized_at','timestamptz',false,NULL)
), constraints AS (
    SELECT contype, conkey, pg_get_constraintdef(oid) AS definition
    FROM pg_catalog.pg_constraint
    WHERE conrelid='app.mail_deliveries'::regclass AND convalidated AND conenforced AND NOT condeferrable
)
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_class WHERE oid='app.mail_deliveries'::regclass
        AND relkind='r' AND relpersistence='p' AND NOT relrowsecurity
        AND relowner=(current_database() || '_migrator')::regrole
)
AND NOT EXISTS (
    SELECT FROM pg_catalog.pg_attribute
    WHERE attrelid='app.mail_deliveries'::regclass AND attnum>0 AND NOT attisdropped
        AND attnotnull AND NOT atthasdef AND attidentity='' AND attgenerated=''
        AND attname NOT IN (SELECT col FROM required)
)
AND NOT EXISTS (
    SELECT FROM required
    LEFT JOIN pg_catalog.pg_attribute a ON attrelid='app.mail_deliveries'::regclass
        AND attname=col AND attnum>0 AND NOT attisdropped
    LEFT JOIN pg_catalog.pg_attrdef ON adrelid=attrelid AND adnum=attnum
    WHERE a.attnum IS NULL OR atttypid<>typ::regtype OR attnotnull<>mandatory
        OR (col='send_by' AND a.atttypmod NOT IN (-1, 6))
        OR attidentity<>'' OR attgenerated<>''
        OR pg_get_expr(adbin,adrelid) IS DISTINCT FROM def
        OR (mandatory AND NOT EXISTS (SELECT FROM constraints WHERE contype='n' AND conkey=ARRAY[a.attnum]))
)
AND (SELECT count(*) FROM pg_catalog.pg_index
    WHERE indrelid='app.mail_deliveries'::regclass AND (indisunique OR indisexclusion))=2
AND ARRAY(SELECT definition FROM constraints) @> ARRAY[
    'PRIMARY KEY (delivery_id)',
    'UNIQUE (delivery_key)',
    'CHECK ((attempt_count >= 0))',
    $$CHECK ((status = ANY (ARRAY['pending'::text, 'sent'::text, 'cancelled'::text, 'failed'::text])))$$,
    $$CHECK (((status <> 'sent'::text) OR ((provider_name IS NOT NULL) AND (provider_message_id IS NOT NULL) AND (finalized_at IS NOT NULL))))$$,
    $$CHECK (((status <> 'cancelled'::text) OR (finalized_at IS NOT NULL)))$$,
    $$CHECK (((status <> 'failed'::text) OR ((last_error_code IS NOT NULL) AND (finalized_at IS NOT NULL))))$$
]`
