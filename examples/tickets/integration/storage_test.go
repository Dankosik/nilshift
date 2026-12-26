//go:build integration

package integration_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/tickets/internal/export"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
)

func TestTicketMigrations(t *testing.T) {
	db := pgtest.Start(t)
	db.Provision(t, "..", "tickets", "app,worker")
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	var empty bool
	if err := admin.QueryRow(t.Context(), `
		SELECT NOT EXISTS (TABLE app.ticket_users)
		    AND NOT EXISTS (TABLE app.tickets)
		    AND NOT EXISTS (TABLE app.ticket_exports)`).Scan(&empty); err != nil || !empty {
		t.Fatalf("unexpected bootstrap data: %v", err)
	}
	out, err := db.Migration(t, "..", "tickets").CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte("applied=0")) {
		t.Fatalf("repeat migration: %s (%v)", out, err)
	}
	if _, err := admin.Exec(t.Context(), "REVOKE UPDATE (lock_anchor) ON app.ticket_members FROM tickets_worker"); err != nil {
		t.Fatal(err)
	}
	out, err = db.Migration(t, "..", "tickets").CombinedOutput()
	if err == nil || !bytes.Contains(out, []byte("migration_postconditions")) {
		t.Fatalf("missing access lock grant: %s (%v)", out, err)
	}
}

func TestTicketAccess(t *testing.T) {
	db := tickettest.Start(t)
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, db.DSN("tickets_app"))
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	admin := tickettest.Connect(t, db.AdminDSN("tickets"))
	for _, caller := range []struct{ issuer, subject, user string }{
		{tickettest.Issuer, tickettest.Subject, tickettest.UserID},
		{tickettest.Issuer, tickettest.OtherSubject, tickettest.OtherUserID},
		{tickettest.OtherIssuer, tickettest.Subject, tickettest.ForeignUserID},
		{tickettest.Issuer, tickettest.Subject, tickettest.UserID},
	} {
		pool.Reset()
		got, err := export.Resolve(ctx, pool, caller.issuer, caller.subject)
		if err != nil || got != caller.user {
			t.Fatalf("caller %v resolved to %q (%v)", caller, got, err)
		}
	}
	if _, err := export.Resolve(ctx, pool, tickettest.OtherIssuer, tickettest.OtherSubject); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unknown identity: %v", err)
	}
	assertAccess := func(tenant, user string, want bool) {
		t.Helper()
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			got, err := export.LockAccess(ctx, tx, tenant, user)
			if got != want {
				t.Errorf("access for %s/%s = %v, want %v", tenant, user, got, want)
			}
			return err
		})
		tickettest.Check(t, err)
	}
	assertAccess(tickettest.TenantID, tickettest.UserID, true)
	assertAccess(tickettest.OtherTenantID, tickettest.OtherUserID, false)
	for _, change := range []string{"active=false", "active=true, can_export=false"} {
		_, err := admin.Exec(ctx, "UPDATE app.ticket_members SET "+change+" WHERE tenant_id=$1 AND user_id=$2", tickettest.TenantID, tickettest.UserID)
		tickettest.Check(t, err)
		assertAccess(tickettest.TenantID, tickettest.UserID, false)
		assertAccess(tickettest.OtherTenantID, tickettest.UserID, true)
		assertAccess(tickettest.TenantID, tickettest.OtherUserID, true)
	}
}
