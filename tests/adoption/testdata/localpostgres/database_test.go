package studio_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

func testMembership(t *testing.T, app *pgxpool.Pool, control *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const join = "INSERT INTO app.members (id) VALUES (7)"
	const revoke = "DELETE FROM app.members WHERE id = 7"
	if _, err := control.Exec(ctx, join); err != nil {
		t.Fatal(err)
	}
	deny(t, app, revoke)
	deny(t, app, "UPDATE app.members SET id = 8 WHERE id = 7")
	deny(t, app, "TRUNCATE app.members")
	const register = "INSERT INTO app.devices (id) SELECT $1 WHERE EXISTS (SELECT FROM app.members WHERE id = $2)"
	if tag, err := app.Exec(ctx, register, 42, 7); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("member registration: %v, %v", tag, err)
	}
	if _, err := control.Exec(ctx, revoke); err != nil {
		t.Fatal(err)
	}
	deny(t, app, join)
	if tag, err := app.Exec(ctx, register, 43, 7); err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("registration after revocation: %v, %v", tag, err)
	}
	var ok bool
	if err := control.QueryRow(ctx, `SELECT session_user = 'studio_migrator' AND current_user = session_user
		AND NOT EXISTS (SELECT FROM app.members)
		AND (SELECT array_agg(id) FROM app.devices) = ARRAY[42]::bigint[]`).Scan(&ok); err != nil || !ok {
		t.Fatalf("unexpected role, membership or registered devices: %v", err)
	}
}

func TestLocalDatabase(t *testing.T) {
	db := postgrestest.Start(t, "./cmd/migrate")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	app, err := postgres.NewPool(ctx, "studio", db.App)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	var control *pgx.Conn
	t.Run("membership", func(t *testing.T) {
		control = db.MigratorConn(t)
		testMembership(t, app, control)
	})
	if control != nil && !control.IsClosed() {
		t.Fatal("migrator connection outlived its test")
	}
	var other postgres.Config
	t.Run("mail", func(t *testing.T) {
		mail := postgrestest.Start(t, "./cmd/mail")
		other = mail.App
		if db.App.Address == other.Address {
			t.Fatal("two runs share a server")
		}
		testMail(t, mail)
	})
	for _, path := range []string{other.PasswordFile, other.CAFile} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("second run left credentials behind")
		}
	}
	if got := db.Migrate(t); got != "applied=0" {
		t.Fatalf("repeat release: %s", got)
	}
	var ok bool
	if err := app.QueryRow(t.Context(), `SELECT current_user='studio_app' AND to_regrole('studio_worker') IS NULL
		AND EXISTS (SELECT FROM app.devices WHERE id=42)`).Scan(&ok); err != nil || !ok {
		t.Fatalf("app role or persisted device: %v", err)
	}
	for _, sql := range []string{"DELETE FROM app.devices", "CREATE TABLE app.extra(id int)", "SELECT * FROM migrations.applied_checksums"} {
		deny(t, app, sql)
	}
}

func deny(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	_, err := pool.Exec(t.Context(), sql)
	if e, ok := errors.AsType[*pgconn.PgError](err); !ok || e.Code != pgerrcode.InsufficientPrivilege {
		t.Fatalf("expected insufficient privilege for %s: %v", sql, err)
	}
}

func testMail(t *testing.T, db *postgrestest.Database) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	app, err := postgres.NewPool(ctx, "studio", db.App)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	worker, err := postgres.NewWorkerPool(ctx, "studio", db.Worker)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.Close()
	const enqueue = `INSERT INTO app.mail_deliveries
		(delivery_id, delivery_key, source_kind, source_id, template_name, template_version, send_by)
		VALUES (gen_random_uuid(), 'booking', 'visit', gen_random_uuid(), 'confirmed', 1, now())`
	if _, err := app.Exec(ctx, enqueue); err != nil {
		t.Fatal(err)
	}
	deny(t, worker, enqueue)
	deny(t, app, "SELECT * FROM app.mail_deliveries")
	deny(t, worker, "CREATE TABLE app.extra(id int)")
	if got := db.Migrate(t); got != "applied=0" {
		t.Fatalf("repeat release: %s", got)
	}
	var ok bool
	if err := worker.QueryRow(t.Context(), `SELECT current_user='studio_worker' AND to_regclass('app.devices') IS NULL
		AND EXISTS (SELECT FROM app.mail_deliveries WHERE delivery_key='booking')`).Scan(&ok); err != nil || !ok {
		t.Fatalf("worker role or persisted delivery: %v", err)
	}
}
