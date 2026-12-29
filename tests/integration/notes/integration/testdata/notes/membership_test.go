//go:build integration

package legacy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func TestMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	e := setupRollbackEnv(t, ctx)
	check := func(who notes.Identity, want notes.Member, failure error) {
		t.Helper()
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got, err := who.LockEditor(ctx, tx)
		if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
			t.Fatal(rollbackErr)
		}
		if !errors.Is(err, failure) || got != want {
			t.Fatalf("member = %+v, error %v, want %+v, %v", got, err, want, failure)
		}
	}
	const issuer = "https://notes.test"
	alice := notes.Identity{Issuer: issuer, Subject: "alice"}
	owner := notes.Member{SpaceID: 1, Actor: 7}
	for _, sid := range []string{"original", "renewed"} {
		access := identity.Access{Issuer: issuer, Subject: "alice", SID: sid}
		check(notes.Identity{Issuer: access.Issuer, Subject: access.Subject}, owner, nil)
	}
	check(notes.Identity{Issuer: issuer, Subject: "bob"}, notes.Member{SpaceID: 1, Actor: 8}, nil)
	check(notes.Identity{Issuer: issuer, Subject: "reader"}, notes.Member{}, notes.ErrPermission)
	check(notes.Identity{Issuer: "https://other.test", Subject: "alice"}, notes.Member{SpaceID: 2, Actor: 7}, nil)
	check(notes.Identity{Issuer: "https://unknown.test", Subject: "alice"}, notes.Member{}, notes.ErrPermission)
	check(notes.Identity{}, notes.Member{}, notes.ErrPermission)

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, lockErr := alice.LockEditor(ctx, tx)
	_, compete := e.observer.Exec(ctx, "SELECT FROM app.space_member WHERE space_id=1 AND actor=7 FOR NO KEY UPDATE NOWAIT")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if p, ok := errors.AsType[*pgconn.PgError](compete); !ok || p.Code != pgerrcode.LockNotAvailable || lockErr != nil || got != owner {
		t.Fatal("editor did not hold the membership against revocation")
	}
	setRights := func(read, edit bool) {
		t.Helper()
		if _, err := e.observer.Exec(ctx, "UPDATE app.space_member SET can_read=$1, can_edit=$2 WHERE space_id=1 AND actor=7", read, edit); err != nil {
			t.Fatal(err)
		}
	}
	setRights(false, true)
	check(alice, notes.Member{}, notes.ErrPermission)
	setRights(true, false)
	check(alice, notes.Member{}, notes.ErrPermission)
	setRights(true, true)
	check(alice, owner, nil)
	if _, err := e.observer.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON app.space_member FROM notes_app"); err != nil {
		t.Fatal(err)
	}
	if e.notes.Check(ctx) == nil {
		t.Fatal("missing lock grant passed readiness")
	}
	tx, err = e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err = alice.LockEditor(ctx, tx)
	if rollbackErr := tx.Rollback(ctx); rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	if p, ok := errors.AsType[*pgconn.PgError](err); !ok || p.Code != pgerrcode.InsufficientPrivilege || got != (notes.Member{}) {
		t.Fatal("database error was lost or returned a member")
	}
	if _, err := e.observer.Exec(ctx, "GRANT UPDATE (lock_anchor) ON app.space_member TO notes_app"); err != nil {
		t.Fatal(err)
	}
	if err := e.notes.Check(ctx); err != nil {
		t.Fatal(err)
	}
	check(alice, owner, nil)
}
