package main

import (
	"embed"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
)

func approvals(files embed.FS) migrate.Options {
	opts := jobsmigrate.AppProducer("estimates", migrate.Input{FS: files})
	return opts.WithChecks(
		migrate.PrimaryKey("app.estimates", "tenant_id", "id"),
		migrate.PrimaryKey("app.estimate_access", "tenant_id", "estimate_id", "employee_id"),
		migrate.PrimaryKey("app.estimate_approvals", "number"),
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
				AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'app.estimates'::regclass
					AND tgname = 'require_new_revision' AND tgenabled IN ('O','A')
					AND tgfoid = 'app.require_new_revision()'::regprocedure)`},
	)
}
