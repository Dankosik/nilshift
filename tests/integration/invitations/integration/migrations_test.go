//go:build integration

package integration_test

import (
	"bytes"
	"errors"
	"os"
	"testing"
	"testing/fstest"

	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/invitations"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/webhooks"
)

func TestRetainExistingTrackingHistory(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "invitations", "app,worker")
	opts := webhooks.ExistingTrackingMigrations()
	opts.Config = c.Config("invitations_migrator")
	history := fstest.MapFS{}
	for _, file := range []string{"00003_river.sql", "00004_delivery_only.sql", "00005_resends.sql"} {
		data, err := os.ReadFile("../jobs/migrations/" + file)
		check(t, err)
		history[file] = &fstest.MapFile{Data: data}
	}
	previous := opts.WithChecks()
	previous.Extra[0].FS = history
	previous.River.Privileges = migrate.Check{
		Name: "legacy.cleanup", Requires: "worker",
		SQL: "SELECT has_table_privilege('invitations_worker','app.river_job','DELETE')",
	}
	if n, err := migrate.Run(t.Context(), previous); err != nil || n != 9 {
		t.Fatalf("previous tracking release: applied=%d err=%v", n, err)
	}
	for _, want := range []string{"applied=2\n", "applied=0\n"} {
		out, err := c.Migration(t, "../jobs/webhooks/existing", "invitations").CombinedOutput()
		if err != nil || string(out) != want {
			t.Fatalf("tracking upgrade: %v %s", err, out)
		}
	}
	admin := connectConn(t, c.AdminDSN("invitations"))
	operator := c.WebhookOperator(t, admin, "invitations")
	cleanup := c.JobOperator(t, admin)
	if _, err := operator.Exec(t.Context(), "DELETE FROM app.river_job WHERE false"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("webhook operator deletion: %v", err)
	}
	if _, err := cleanup.Exec(t.Context(), "SELECT * FROM app.webhook_actions"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("cleanup role accessed webhook evidence: %v", err)
	}
	fresh := webhooks.Migrations()
	fresh.Config = opts.Config
	if n, err := migrate.Run(t.Context(), fresh); n != 0 || !errors.Is(err, migrate.ErrHistory) {
		t.Fatalf("accepted incompatible history: applied=%d err=%v", n, err)
	}
}

func TestTrackingAfterRetentionUpgrade(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "invitations", "app,worker")
	opts := webhooks.RetainedTrackingMigrations()
	opts.Config = c.Config("invitations_migrator")
	previous := fstest.MapFS{}
	for _, name := range []string{"00003_river.sql", "00004_delivery_only.sql", "00005_resends.sql", "00010_retain_jobs.sql"} {
		data, err := os.ReadFile("../jobs/migrations/" + name)
		check(t, err)
		previous[name] = &fstest.MapFile{Data: data}
	}
	opts.Extra[0].FS = previous
	if n, err := migrate.Run(t.Context(), opts); err != nil || n != 10 {
		t.Fatalf("previous tracking release: applied=%d err=%v", n, err)
	}
	admin := connectConn(t, c.AdminDSN("invitations"))
	expect(t, admin, `SELECT array_agg(filename ORDER BY version) = ARRAY[
		'00011_delivery.sql','00012_webhooks.sql','00013_webhook_recovery.sql','00014_request_witness.sql']
		FROM migrations.applied_checksums WHERE version>10`)
	for _, want := range []string{"applied=1\n", "applied=0\n"} {
		out, err := c.Migration(t, "../jobs/webhooks/retained", "invitations").CombinedOutput()
		if err != nil || string(out) != want {
			t.Fatalf("tracking upgrade: %v %s", err, out)
		}
	}
}

func TestPreviousMailSource(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "invitations", "app,worker")
	const river = "00003_river.sql"
	data, err := os.ReadFile("../events/migrations/" + river)
	check(t, err)
	n, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "invitations", Roles: []string{"app", "worker"}, Base: invitations.Migrations(),
		Config: c.Config("invitations_migrator"),
		River: migrate.River{
			Apply: jobsmigrate.Apply,
			Privileges: migrate.Check{
				Name: "legacy.cleanup", Requires: "worker",
				SQL: "SELECT has_table_privilege('invitations_worker','app.river_job','DELETE')",
			},
		},
		Extra:  []migrate.Input{{FS: fstest.MapFS{river: &fstest.MapFile{Data: data}}}},
		Checks: []migrate.Check{migrate.Receipts()},
	})
	if n != 3 || err != nil {
		t.Fatalf("previous events: applied=%d err=%v", n, err)
	}
	app := connectConn(t, c.DSN("invitations_app"))
	var id string
	check(t, app.QueryRow(t.Context(), `INSERT INTO app.invitations (team_id,id,created_by,email)
		VALUES(gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'old@example.test') RETURNING id::text`).Scan(&id))
	out, err := c.Migration(t, "../events", "invitations").CombinedOutput()
	if err != nil || string(out) != "applied=3\n" {
		t.Fatalf("upgrade: %v %s", err, out)
	}
	c.ProvisionReader(t, "invitations", "invitation_mail_source")
	reader := connectConn(t, c.DSN("invitations_reader"))
	expect(t, app, "SELECT email='old@example.test' AND NOT access_revoked FROM app.invitations WHERE id=$1", id)
	expect(t, reader, "SELECT email='old@example.test' AND NOT access_revoked FROM app.invitation_mail_source WHERE id=$1", id)
}

func TestInvitationRequiredEmail(t *testing.T) {
	site := newSite(t)
	ctx := t.Context()
	opened, err := svc.Profile(svc.NoDelivery).Open(site.App)
	check(t, err)
	cleanupResources(t, opened.Close)
	check(t, opened.CheckStartup(ctx))
	site.exec(t, `ALTER TABLE app.invitations ALTER COLUMN email DROP NOT NULL;
		INSERT INTO app.invitations (team_id,id,created_by,email)
			VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),NULL);
		ALTER TABLE app.invitations ADD CONSTRAINT required_email NOT NULL email NOT VALID`)
	applied, err := migrate.Run(ctx, migrate.Options{
		Owner: "invitations", Roles: []string{"app"}, Base: invitations.Migrations(),
		Config: site.Cluster.Config("invitations_migrator"),
		Checks: []migrate.Check{migrate.Receipts()},
	})
	if applied != 0 || !errors.Is(err, migrate.ErrPostconditions) {
		t.Errorf("unvalidated email constraint: applied=%d err=%v", applied, err)
	}
	if err := opened.CheckStartup(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Errorf("startup with historical NULL email: %v", err)
	}
	site.exec(t, `UPDATE app.invitations SET email='alex@example.test' WHERE email IS NULL;
		ALTER TABLE app.invitations VALIDATE CONSTRAINT required_email`)
	migrateInvitations(t, site.Cluster, 0)
	site.exec(t, "ALTER TABLE app.invitations ADD COLUMN optional_note text")
	check(t, opened.CheckStartup(ctx))
}

func TestInvitationHistory(t *testing.T) {
	t.Run("receipt column type", func(t *testing.T) {
		site := newSite(t)
		inv := svc.Invitations{DB: site.App}
		site.exec(t, "ALTER TABLE app.request_receipt ALTER COLUMN response_version TYPE integer")
		if err := inv.Checks().Schema(t.Context()); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("schema with an integer receipt version: got %v, want target rejection", err)
		}
		site.exec(t, "ALTER TABLE app.request_receipt ALTER COLUMN response_version TYPE bigint")
		check(t, inv.Checks().Schema(t.Context()))
	})
	t.Run("receipt conflict target", func(t *testing.T) {
		site := newSite(t)
		ctx := t.Context()
		opened, err := svc.Profile(svc.NoDelivery).Open(site.App)
		check(t, err)
		cleanupResources(t, opened.Close)
		check(t, opened.CheckStartup(ctx))
		site.exec(t, "ALTER TABLE app.request_receipt DROP CONSTRAINT request_receipt_pkey")
		if err := opened.CheckStartup(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("startup without a unique receipt key: got %T, want postgres target rejection", err)
		}
		site.exec(t, "ALTER TABLE app.request_receipt ADD PRIMARY KEY (tenant_id, principal_id, operation, idempotency_key)")
		check(t, opened.CheckStartup(ctx))
	})
	t.Run("repeat", func(t *testing.T) {
		db := startDB(t)
		migrateInvitations(t, db.Cluster, 0)
		service := svc.Invitations{DB: db.App}
		check(t, service.Checks().Schema(t.Context()))
		_, err := db.Admin.Exec(t.Context(), "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT")
		check(t, err)
		if !errors.Is(service.Checks().Schema(t.Context()), postgres.ErrTarget) {
			t.Fatal("startup accepted an unusable receipt timestamp")
		}
	})
	for _, tc := range []struct {
		name, seed, intact, failure string
	}{
		{
			"release",
			"INSERT INTO app.invitation VALUES (gen_random_uuid(),'team','author',gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitations') IS NULL FROM app.invitation",
			"migration_failed",
		},
		{
			"authorization",
			"INSERT INTO app.invitations (team_id,id,created_by,email) VALUES (gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'alex@example.test')",
			"SELECT email='alex@example.test' AND to_regclass('app.invitation') IS NULL FROM app.invitations",
			"migration_history",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := pgtest.Start(t)
			cluster.Prepare(t, "invitations", "app")
			old := "../../../../tests/fixtures/authorization/services/invitations/migrations"
			count := 2
			if tc.name == "release" {
				old = t.TempDir()
				const name = "/00001_invitation.sql"
				data, err := os.ReadFile("../migrations" + name)
				check(t, err)
				check(t, os.WriteFile(old+name, data, 0o600))
				count = 1
			}
			applied, err := migrate.Run(t.Context(), migrate.Options{
				Owner: "invitations", Roles: []string{"app"},
				Base: migrate.Input{FS: os.DirFS(old)}, Config: cluster.Config("invitations_migrator"),
			})
			if err != nil || applied != count {
				t.Fatalf("legacy installation: applied=%d err=%v", applied, err)
			}
			ctx := t.Context()
			admin := connectConn(t, cluster.AdminDSN("invitations"))
			if _, err := admin.Exec(ctx, tc.seed); err != nil {
				t.Fatal(err)
			}
			out, err := cluster.Migration(t, "..", "invitations").CombinedOutput()
			if err == nil || !bytes.Contains(out, []byte(tc.failure)) {
				t.Fatalf("expected %s", tc.failure)
			}
			var intact bool
			if err := admin.QueryRow(ctx, tc.intact).Scan(&intact); err != nil || !intact {
				t.Fatalf("legacy invitation did not survive refused upgrade: %v", err)
			}
		})
	}
}
