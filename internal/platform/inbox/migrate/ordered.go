package inboxmigrate

import "example.com/backend/internal/platform/postgres/migrate"

const (
	VerifyOrderedSQL            = migrate.RuntimeRolesSQL + ", profile AS (SELECT false AS publishes)" + orderedView
	VerifyOrderedPublicationSQL = migrate.RuntimeRolesSQL + ", profile AS (SELECT true AS publishes)" + orderedView
)

const orderedView = `
, expected AS (
	SELECT * FROM (VALUES
		('logical_consumer','text',true,false,false),
		('event_id','uuid',true,false,false),
		('entity','text',true,false,false),
		('revision','bigint',true,false,false),
		('delivery','jsonb',true,false,false),
		('received_at','timestamp with time zone',false,false,false),
		('status','text',false,true,false),
		('ready','boolean',false,false,false),
		('continuation_id','uuid',false,true,true),
		('publication_job_id','bigint',false,true,true),
		('publication_binding','bytea',false,true,true)
	) AS spec(col,typ,ins,upd,publication_only),profile
	WHERE publishes OR NOT publication_only
)
SELECT EXISTS (SELECT FROM information_schema.views
	WHERE table_schema='app' AND table_name='inbox_revisions'
	AND is_updatable='YES' AND is_insertable_into='YES')
AND EXISTS (SELECT FROM pg_class WHERE oid='app.inbox_revisions'::regclass
	AND relowner=current_user::regrole AND 'security_invoker=true'=ANY(reloptions))
AND (SELECT count(*) FROM information_schema.columns WHERE table_schema='app' AND table_name='inbox_revisions')
	= (SELECT count(*) FROM expected)
AND bool_or(worker) AND bool_and(scoped AND column_name IS NOT NULL
	AND (data_type=typ OR (col='entity' AND data_type='uuid'))
	AND (NOT (ins OR upd) OR is_updatable='YES')
	AND NOT has_table_privilege(login,'app.inbox_revisions','DELETE,TRUNCATE,TRIGGER,MAINTAIN')
	AND NOT has_column_privilege(login,'app.inbox_revisions',col,'REFERENCES')
	AND has_column_privilege(login,'app.inbox_revisions',col,'SELECT')=worker
	AND has_column_privilege(login,'app.inbox_revisions',col,'INSERT')=(worker AND ins)
	AND has_column_privilege(login,'app.inbox_revisions',col,'UPDATE')=(worker AND upd))
FROM rights CROSS JOIN expected
LEFT JOIN information_schema.columns ON table_schema='app' AND table_name='inbox_revisions' AND column_name=col`
