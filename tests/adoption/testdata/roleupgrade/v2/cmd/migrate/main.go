package main

import (
	"embed"

	jobsmigrate "example.org/rolehandoff/internal/platform/jobs/jobsmigrate"
	"example.org/rolehandoff/internal/platform/postgres"
	"example.org/rolehandoff/internal/platform/postgres/migrate"
)

//go:embed migrations/*.sql
var files embed.FS

func main() {
	opts := jobsmigrate.AppProducer("handoff", migrate.Input{FS: files})
	opts.WithChecks(
		migrate.Receipts(),
		migrate.PrimaryKey("app.permit_issuer", "tenant_id", "account_id"),
		migrate.RequiredColumn("app.permit_issuer", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.permit_issuer", "account_id", "uuid"),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.permit_issuer", Select: true, Update: []string{"lock_anchor"}}),
		migrate.PrimaryKey("app.permit_viewer", "tenant_id", "account_id"),
		migrate.RequiredColumn("app.permit_viewer", "tenant_id", "uuid"),
		migrate.RequiredColumn("app.permit_viewer", "account_id", "uuid"),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.permit_viewer", Select: true}),
		migrate.PrimaryKey("app.permit", "tenant_id", "id"),
		migrate.RequiredColumn("app.permit", "code", "text"),
		migrate.RequiredColumn("app.permit", "accepted_at", "timestamptz"),
		migrate.InsertColumns("app.permit", "tenant_id", "id", "author_id", "request_key", "code", "accepted_at"),
		migrate.TablePrivileges("app", postgres.TableAccess{Table: "app.permit", Select: true, Insert: true}),
		migrate.PrimaryKey("app.permit_fulfillment", "tenant_id", "permit_id"),
		migrate.RequiredColumn("app.permit_fulfillment", "code", "text"),
		migrate.RequiredColumn("app.permit_fulfillment", "status", "text"),
		migrate.InsertColumns("app.permit_fulfillment", "tenant_id", "permit_id", "code", "status", "release_tag"),
		migrate.TablePrivileges("worker", postgres.TableAccess{Table: "app.permit_fulfillment", Select: true, Insert: true}),
		migrate.Check{Name: "permit.v2_columns", SQL: `SELECT pg_typeof((NULL::app.permit).summary) = 'text'::regtype
			AND pg_typeof((NULL::app.permit_fulfillment).release_tag) = 'text'::regtype`},
		migrate.Check{Name: "permit_board.view", SQL: `SELECT c.relkind = 'v'
			AND c.relowner = 'handoff_migrator'::regrole
			AND coalesce('security_barrier=true' = ANY(c.reloptions), false)
			AND pg_typeof((NULL::app.permit_board).tenant_id) = 'uuid'::regtype
			AND pg_typeof((NULL::app.permit_board).permit_id) = 'uuid'::regtype
			AND pg_typeof((NULL::app.permit_board).code) = 'text'::regtype
			AND pg_typeof((NULL::app.permit_board).status) = 'text'::regtype
			AND pg_typeof((NULL::app.permit_board).release_tag) = 'text'::regtype
			AND NOT has_table_privilege('handoff_app', c.oid, 'SELECT,INSERT,UPDATE,DELETE')
			AND NOT has_table_privilege('handoff_worker', c.oid, 'SELECT,INSERT,UPDATE,DELETE')
			AND NOT EXISTS (SELECT FROM aclexplode(c.relacl)
				WHERE grantee <> c.relowner
					AND (is_grantable OR grantee <> to_regrole('handoff_reader') OR privilege_type <> 'SELECT'))
			FROM pg_catalog.pg_class c
			WHERE c.oid = 'app.permit_board'::regclass`},
	).Main()
}
