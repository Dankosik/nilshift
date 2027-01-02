package main

import (
	"embed"

	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

func approvals(files embed.FS) migrate.Options {
	opts := jobsmigrate.AppProducer("estimates", migrate.Input{FS: files})
	return opts.WithChecks(
		migrate.PrimaryKey("app.estimates", "tenant_id", "id"),
		migrate.PrimaryKey("app.estimate_access", "tenant_id", "estimate_id", "employee_id"),
		migrate.PrimaryKey("app.estimate_approvals", "number"),
		migrate.RequiredColumn("app.estimates", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.estimates", "id", "uuid"),
		migrate.RequiredColumn("app.estimates", "revision", "bigint"),
		migrate.RequiredColumn("app.estimates", "amount_minor", "bigint"),
		migrate.RequiredColumn("app.estimate_access", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.estimate_access", "estimate_id", "uuid"),
		migrate.RequiredColumn("app.estimate_access", "employee_id", "uuid"),
		migrate.RequiredColumn("app.estimate_access", "can_approve", "boolean"),
		migrate.RequiredColumn("app.estimate_approvals", "number", "bigint"),
		migrate.RequiredColumn("app.estimate_approvals", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.estimate_approvals", "employee_id", "uuid"),
		migrate.RequiredColumn("app.estimate_approvals", "request_key", "uuid"),
		migrate.RequiredColumn("app.estimate_approvals", "estimate_id", "uuid"),
		migrate.RequiredColumn("app.estimate_approvals", "revision", "bigint"),
		migrate.RequiredColumn("app.estimate_approvals", "amount_minor", "bigint"),
		migrate.RequiredColumn("app.estimate_approvals", "approved_at", "timestamptz"),
		migrate.Check{Name: "lock_columns", SQL: `SELECT count(*) = 2 FROM pg_catalog.pg_attribute
			WHERE attrelid IN ('app.estimates'::regclass, 'app.estimate_access'::regclass)
				AND attname = 'lock_only' AND atttypid = 'boolean'::regtype AND attgenerated = 'v'`},
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.estimate_approvals", Select: true, Insert: true}),
		migrate.Check{Name: "approval_history", SQL: `
			WITH keys AS (
				SELECT conname, ARRAY(
					SELECT attname::text FROM unnest(conkey) WITH ORDINALITY AS k(num, pos)
					JOIN pg_attribute ON attrelid = conrelid AND attnum = num ORDER BY pos
				) AS columns
				FROM pg_constraint WHERE conrelid = 'app.estimate_approvals'::regclass
					AND contype = 'u' AND convalidated AND conenforced AND NOT condeferrable
			)
			SELECT EXISTS (SELECT FROM keys WHERE conname = 'approval_per_request'
					AND columns = ARRAY['tenant_id','employee_id','request_key'])
				AND EXISTS (SELECT FROM keys WHERE conname = 'approval_per_revision'
					AND columns = ARRAY['tenant_id','estimate_id','revision'])
				AND EXISTS (SELECT FROM pg_attribute WHERE attrelid = 'app.estimate_approvals'::regclass
					AND attname = 'number' AND attidentity = 'a')
				AND EXISTS (SELECT FROM pg_attribute JOIN pg_attrdef ON adrelid = attrelid AND adnum = attnum
					WHERE attrelid = 'app.estimate_approvals'::regclass AND attname = 'approved_at'
					AND pg_get_expr(adbin, adrelid) = 'clock_timestamp()')
				AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'app.estimates'::regclass
					AND tgname = 'require_new_revision' AND tgenabled IN ('O','A')
					AND tgfoid = 'app.require_new_revision()'::regprocedure)`},
	)
}
