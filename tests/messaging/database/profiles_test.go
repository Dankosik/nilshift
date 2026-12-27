//go:build integration

package database_test

import (
	"errors"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestLabReceiptUpgrade(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "lab", "app")
	admin := connect(t, c.AdminDSN("lab"))
	snapshot := func(path string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte(platformSchema(t, path))}
	}
	files := fstest.MapFS{"00001_receipt.sql": snapshot("idempotency/schema.sql")}
	base := migrate.Input{FS: files}
	extra := fstest.MapFS{
		"00003_river.sql":    snapshot("jobs/migrate/schema.sql"),
		"00004_enqueue.sql":  snapshot("jobs/migrate/enqueue_app.sql"),
		"00005_mail.sql":     snapshot("mail/enqueue/schema.sql"),
		"00006_mail_app.sql": snapshot("mail/enqueue/enqueue_app.sql"),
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
	appOnly := migrate.WithReceiptVerification(migrate.Options{Owner: "lab", Roles: []string{"app"}, Base: base})
	release(appOnly, 1, nil)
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
	local := migrate.WithReceiptVerification(mailmigrate.AppProducer("lab", base, migrate.Input{FS: extra}))
	release(local, 4, nil)
	sql(t, admin, "REVOKE INSERT ON app.request_receipt FROM lab_app")
	release(local, 0, migrate.ErrPostconditions)
	sql(t, admin, "GRANT INSERT ON app.request_receipt TO lab_app; TRUNCATE public.observed")
	release(local, 0, nil)
	assert(t, admin, "SELECT NOT EXISTS(TABLE public.observed)")
}
