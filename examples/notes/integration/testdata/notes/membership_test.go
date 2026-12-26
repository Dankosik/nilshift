//go:build integration

package notes

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/identity/bearer"
)

func TestMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	e := setupRollbackEnv(t, ctx)
	check := func(who Identity, want Member, failure error) {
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
	alice := Identity{Issuer: issuer, Subject: "alice"}
	owner := Member{SpaceID: 1, Actor: 7}
	for _, sid := range []string{"original", "renewed"} {
		access := identity.Access{Issuer: issuer, Subject: "alice", SID: sid}
		check(Identity{Issuer: access.Issuer, Subject: access.Subject}, owner, nil)
	}
	check(Identity{Issuer: issuer, Subject: "bob"}, Member{SpaceID: 1, Actor: 8}, nil)
	check(Identity{Issuer: issuer, Subject: "reader"}, Member{}, ErrPermission)
	check(Identity{Issuer: "https://other.test", Subject: "alice"}, Member{SpaceID: 2, Actor: 7}, nil)
	check(Identity{Issuer: "https://unknown.test", Subject: "alice"}, Member{}, ErrPermission)
	check(Identity{}, Member{}, ErrPermission)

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
	check(alice, Member{}, ErrPermission)
	setRights(true, false)
	check(alice, Member{}, ErrPermission)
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
	if p, ok := errors.AsType[*pgconn.PgError](err); !ok || p.Code != pgerrcode.InsufficientPrivilege || got != (Member{}) {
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
