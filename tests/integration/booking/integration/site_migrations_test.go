//go:build integration

package booking_test

import (
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/integration/booking/schema"
)

func TestSiteMigrations(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	ctx := t.Context()
	base := migrate.Options{Owner: "booking", Roles: []string{"app"}, Base: schema.Migrations(), Config: cluster.Config("booking_migrator")}
	_, err := migrate.Run(ctx, base)
	check(t, err)
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer func() { check(t, admin.Close(ctx)) }()
	var minimal bool
	check(t, admin.QueryRow(ctx, `SELECT NOT has_any_column_privilege('booking_app','app.customers','INSERT')
		AND to_regclass('app.identity_sessions') IS NULL`).Scan(&minimal))
	if !minimal {
		t.Fatal("base granted registration or installed sessions")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (issuer) ON app.customers TO booking_app")
	check(t, err)
	if _, err := migrate.Run(ctx, base); !errors.Is(err, migrate.ErrPostconditions) {
		t.Fatalf("base accepted registration privileges: %v", err)
	}
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.customers FROM booking_app")
	check(t, err)
	const registration = `SELECT has_column_privilege('booking_app', 'app.customers', 'issuer', 'INSERT')
		AND has_column_privilege('booking_app', 'app.customers', 'subject', 'INSERT')
		AND NOT has_column_privilege('booking_app', 'app.customers', 'account_id', 'INSERT')`
	site := migrate.Options{
		Owner: base.Owner, Roles: base.Roles, Config: base.Config, Base: schema.SiteBase(),
		Extra:  []migrate.Input{{FS: os.DirFS("site"), VerifySQL: registration}},
		Checks: []migrate.Check{migrate.Sessions()},
	}
	for _, want := range []int{4, 0} {
		applied, err := migrate.Run(ctx, site)
		if err != nil || applied != want {
			t.Fatalf("site applied %d, want %d, error %v", applied, want, err)
		}
	}
	client, err := pgx.Connect(ctx, cluster.DSN("booking_app"))
	check(t, err)
	defer func() { check(t, client.Close(ctx)) }()
	_, err = client.Exec(ctx, "INSERT INTO app.customers(issuer,subject) VALUES ('https://issuer.test','member')")
	check(t, err)
	for _, grant := range []string{"INSERT (subject) ON app.customers", "SELECT ON app.office_staff", "DELETE ON app.identity_sessions", "INSERT ON app.identity_session_revocations"} {
		_, err = admin.Exec(ctx, "REVOKE "+grant+" FROM booking_app")
		check(t, err)
		if _, err := migrate.Run(ctx, site); !errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("missing %s: %v", grant, err)
		}
		_, err = admin.Exec(ctx, "GRANT "+grant+" TO booking_app")
		check(t, err)
		_, err = migrate.Run(ctx, site)
		check(t, err)
	}
}
