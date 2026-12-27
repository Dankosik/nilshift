//go:build integration

package integration_test

import (
	"bytes"
	"errors"
	"os"
	"testing"
	"testing/fstest"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPreviousMailSource(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "invitations", "app,worker")
	const river = "00003_river.sql"
	data, err := os.ReadFile("../events/migrations/" + river)
	check(t, err)
	n, err := migrate.Run(t.Context(), migrate.WithReceipts(migrate.Options{
		Owner: "invitations", Roles: []string{"app", "worker"}, Base: invitations.Migrations(),
		Config: c.Config("invitations_migrator"), River: jobsmigrate.Apply,
		Extra: []migrate.Input{{FS: fstest.MapFS{river: &fstest.MapFile{Data: data}}}},
	}))
	if n != 3 || err != nil {
		t.Fatalf("previous events: applied=%d err=%v", n, err)
	}
	app := connectConn(t, c.DSN("invitations_app"))
	var id string
	check(t, app.QueryRow(t.Context(), `INSERT INTO app.invitations (team_id,id,created_by,email)
		VALUES(gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'old@example.test') RETURNING id::text`).Scan(&id))
	out, err := c.Migration(t, "../events", "invitations").CombinedOutput()
	if err != nil || string(out) != "applied=1\n" {
		t.Fatalf("upgrade: %v %s", err, out)
	}
	c.ProvisionReader(t, "invitations", "invitation_mail_source")
	reader := connectConn(t, c.DSN("invitations_reader"))
	expect(t, app, "SELECT email='old@example.test' AND NOT access_revoked FROM app.invitations WHERE id=$1", id)
	expect(t, reader, "SELECT email='old@example.test' AND NOT access_revoked FROM app.invitation_mail_source WHERE id=$1", id)
}

func TestInvitationHistory(t *testing.T) {
	t.Run("repeat", func(t *testing.T) {
		db := startDB(t)
		migrateInvitations(t, db.Cluster, 0)
		service := svc.Invitations{DB: db.App}
		check(t, service.CheckSchema(t.Context()))
		_, err := db.Admin.Exec(t.Context(), "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT")
		check(t, err)
		if !errors.Is(service.CheckSchema(t.Context()), postgres.ErrTarget) {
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
			old := "../../../tests/fixtures/authorization/services/invitations/migrations"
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
