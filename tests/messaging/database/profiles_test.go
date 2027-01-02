//go:build integration

package database_test

import (
	"errors"
	"strings"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func testLabReceiptUpgrade(t *testing.T, c *pgtest.Cluster) {
	c.Prepare(t, "lab", "app")
	admin := connect(t, c.AdminDSN("lab"))
	snapshot := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(platformSchema(t, path))}
	}
	files := fstest.MapFS{"00001_receipt.sql": snapshot("idempotency/schema.sql")}
	base := migrate.Input{FS: files}
	extra := fstest.MapFS{
		"00003_river.sql":    snapshot("jobs/jobsmigrate/schema.sql"),
		"00004_enqueue.sql":  snapshot("jobs/jobsmigrate/enqueue_app.sql"),
		"00005_mail.sql":     snapshot("mail/mailenqueue/schema.sql"),
		"00006_mail_app.sql": snapshot("mail/mailenqueue/enqueue_app.sql"),
	}
	release := func(o migrate.Options, want int, failure error) {
		t.Helper()
		o.Config = c.Config("lab_migrator")
		plan, err := o.Plan()
		check(t, err)
		n, err := migrate.Run(t.Context(), o)
		if n != want || !errors.Is(err, failure) {
			t.Fatalf("release applied=%d err=%v, want %d %v", n, err, want, failure)
		}
		var sums []string
		for _, name := range plan.Files {
			file := files[name]
			if file == nil {
				file = extra[name]
			}
			sums = append(sums, sha256Hex(file.Data))
		}
		assertSQL(t, t.Context(), admin, `SELECT array_agg(filename ORDER BY version)=$1
			AND array_agg(sha256 ORDER BY version)=$2 FROM migrations.applied_checksums`, plan.Files, sums)
	}
	appOnly := migrate.Options{Owner: "lab", Roles: []string{"app"}, Base: base}.WithChecks(migrate.Receipts())
	release(appOnly, 1, nil)
	missing := migrate.Options{Owner: "lab", Roles: []string{"app", "worker"}, Base: base}
	release(missing, 0, migrate.ErrPostconditions)
	rolesOnly := migrate.Options{Owner: "lab", Roles: []string{"app"}, Base: base, Config: c.Config("lab_migrator")}
	for _, drift := range []struct{ change, repair string }{
		{"GRANT CREATE ON SCHEMA app TO lab_app", "REVOKE CREATE ON SCHEMA app FROM lab_app"},
		{"GRANT CREATE ON SCHEMA public TO lab_app", "REVOKE CREATE ON SCHEMA public FROM lab_app"},
		{"CREATE TABLE app.stray(id int); ALTER TABLE app.stray OWNER TO lab_app", "DROP TABLE app.stray"},
		{"ALTER ROLE lab_app NOLOGIN", "ALTER ROLE lab_app LOGIN"},
		{"ALTER ROLE lab_app BYPASSRLS", "ALTER ROLE lab_app NOBYPASSRLS"},
		{"GRANT TEMPORARY ON DATABASE lab TO lab_app", "REVOKE TEMPORARY ON DATABASE lab FROM lab_app"},
		{"GRANT lab_migrator TO lab_app", "REVOKE lab_migrator FROM lab_app"},
	} {
		sql(t, admin, drift.change)
		if n, err := migrate.Run(t.Context(), rolesOnly); n != 0 || !errors.Is(err, migrate.ErrPostconditions) || !strings.Contains(err.Error(), "runtime_roles") {
			t.Fatalf("%s got (%d, %v), want runtime_roles postcondition failure", drift.change, n, err)
		}
		sql(t, admin, drift.repair)
		release(rolesOnly, 0, nil)
	}
	app := connect(t, c.DSN("lab_app"))
	assert(t, app, "SELECT to_regrole('lab_worker') IS NULL AND to_regclass('app.river_job') IS NULL")
	sql(t, app, `INSERT INTO app.request_receipt VALUES (gen_random_uuid(),gen_random_uuid(),'order',gen_random_uuid(),
		1,'{}',1,202,'{"accepted":true}',DEFAULT)`)
	sql(t, admin, observeDDL)
	sql(t, admin, "GRANT UPDATE(intent) ON app.request_receipt TO lab_app")
	release(appOnly, 0, migrate.ErrPostconditions)
	assert(t, admin, "SELECT NOT EXISTS(TABLE public.observed)")
	files["00002_correct.sql"] = &fstest.MapFile{Data: []byte("-- +goose Up\nREVOKE UPDATE(intent) ON app.request_receipt FROM lab_app;")}
	release(appOnly, 1, nil)
	deny(t, app, "UPDATE app.request_receipt SET intent='{}'")
	assert(t, app, "SELECT response->>'accepted'='true' AND accepted_at IS NOT NULL FROM app.request_receipt")

	sql(t, admin, "CREATE ROLE lab_worker LOGIN; GRANT USAGE ON SCHEMA app TO lab_worker")
	local := mailmigrate.AppProducer("lab", base, migrate.Input{FS: extra}).WithChecks(migrate.Receipts())
	local = local.WithChecks(migrate.PrimaryKey("app.mail_deliveries", "delivery_id"))
	release(local, 4, nil)
	sql(t, admin, "ALTER TABLE app.mail_deliveries ADD COLUMN optional_note text")
	release(local, 0, nil)
	for _, drift := range []struct{ change, repair string }{
		{"ADD CONSTRAINT only_source EXCLUDE USING btree (source_id WITH =)", "DROP CONSTRAINT only_source"},
		{"ENABLE ROW LEVEL SECURITY", "DISABLE ROW LEVEL SECURITY"},
		{"SET UNLOGGED", "SET LOGGED"},
		{"ALTER COLUMN template_version TYPE integer", "ALTER COLUMN template_version TYPE bigint"},
		{"DROP CONSTRAINT mail_deliveries_status_check", "ADD CHECK (status IN ('pending','sent','cancelled','failed'))"},
	} {
		sql(t, admin, "ALTER TABLE app.mail_deliveries "+drift.change)
		release(local, 0, migrate.ErrPostconditions)
		sql(t, admin, "ALTER TABLE app.mail_deliveries "+drift.repair)
		release(local, 0, nil)
	}
	sql(t, admin, "CREATE ROLE lab_reader")
	for _, grant := range []struct{ change, repair string }{
		{"REVOKE INSERT(source_id) ON app.mail_deliveries FROM lab_app", "GRANT INSERT(source_id) ON app.mail_deliveries TO lab_app"},
		{"GRANT UPDATE(source_id) ON app.mail_deliveries TO lab_app", "REVOKE UPDATE(source_id) ON app.mail_deliveries FROM lab_app"},
		{"GRANT SELECT ON app.mail_deliveries TO lab_reader", "REVOKE SELECT ON app.mail_deliveries FROM lab_reader"},
		{"GRANT SELECT(delivery_key) ON app.mail_deliveries TO lab_reader", "REVOKE SELECT(delivery_key) ON app.mail_deliveries FROM lab_reader"},
		{"GRANT SELECT ON app.mail_deliveries TO PUBLIC", "REVOKE SELECT ON app.mail_deliveries FROM PUBLIC"},
		{"GRANT SELECT ON app.mail_deliveries TO lab_worker WITH GRANT OPTION", "REVOKE GRANT OPTION FOR SELECT ON app.mail_deliveries FROM lab_worker"},
		{"GRANT INSERT(delivery_key) ON app.mail_deliveries TO lab_app WITH GRANT OPTION", "REVOKE GRANT OPTION FOR INSERT(delivery_key) ON app.mail_deliveries FROM lab_app"},
		{"REVOKE SELECT ON app.mail_deliveries FROM lab_worker; GRANT SELECT(delivery_id,delivery_key,source_kind,source_id,template_name,template_version,send_by,status,provider_name,provider_message_id,attempt_count,last_error_code,river_job_id,created_at,finalized_at,optional_note) ON app.mail_deliveries TO lab_worker", "GRANT SELECT ON app.mail_deliveries TO lab_worker"},
	} {
		sql(t, admin, grant.change)
		release(local, 0, migrate.ErrPostconditions)
		sql(t, admin, grant.repair)
		release(local, 0, nil)
	}
	sql(t, admin, "REVOKE INSERT ON app.request_receipt FROM lab_app")
	release(local, 0, migrate.ErrPostconditions)
	sql(t, admin, "GRANT INSERT ON app.request_receipt TO lab_app")
	withWebhook := local
	withWebhook.Roles = []string{"app", "worker", "webhook"}
	release(withWebhook, 0, migrate.ErrPostconditions)
	sql(t, admin, "CREATE ROLE lab_webhook LOGIN; GRANT USAGE ON SCHEMA app TO lab_webhook")
	release(withWebhook, 0, nil)
	sql(t, admin, "GRANT CREATE ON SCHEMA app TO lab_webhook")
	release(withWebhook, 0, migrate.ErrPostconditions)
	sql(t, admin, "REVOKE CREATE ON SCHEMA app FROM lab_webhook; TRUNCATE public.observed")
	release(withWebhook, 0, nil)
	release(local, 0, nil)
	assert(t, admin, "SELECT NOT EXISTS(TABLE public.observed)")
}
