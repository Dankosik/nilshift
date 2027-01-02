//go:build integration

package main_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func (s *site) editRevocation(t *testing.T) {
	s.exec(t, "INSERT INTO app.note(space_id,id,title) VALUES (1,42,'first')")
	prior := s.config.Postgres
	s.config.Postgres.WriteLockTimeoutMillis = 1250
	s.config.Postgres.WriteStatementTimeoutMillis = 1300
	defer func() { s.config.Postgres = prior }()
	p := s.serve(t)
	t.Cleanup(func() { check(t, p.Stop()) })
	get := call{method: "GET", path: "/v2/notes/42", token: s.issuer.Access(t, "alice", "session", "notes-api")}
	edit := call{
		method: "POST", path: get.path + "/rename", token: get.token,
		key: `"30000000-0000-4000-8000-000000000042"`, body: `{"expected":"1","title":"second"}`,
	}
	app, err := pgx.Connect(t.Context(), s.cluster.DSN("notes_app"))
	check(t, err)
	defer func() { check(t, app.Close(t.Context())) }()
	var workers sync.WaitGroup
	defer workers.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	startEdit := func() <-chan probe.HTTPResult {
		req := edit.request(t, p)
		done := make(chan probe.HTTPResult, 1)
		workers.Go(func() { done <- probe.SendWith(s.client, req, 4096) })
		return done
	}
	const waiting = `SELECT EXISTS (SELECT FROM pg_stat_activity
		WHERE usename='notes_app' AND $1=ANY(pg_blocking_pids(pid)))`

	s.exec(t, "BEGIN; UPDATE app.space_member SET can_read=false, can_edit=false WHERE space_id=1 AND actor=7")
	s.expect(t, p, get, 200, `{"title":"first","revision":"1"}`)
	denied := startEdit()
	pgtest.AwaitSQLWhileRunning(t, app, p.Process, time.Second, 5*time.Millisecond, waiting, s.admin.PgConn().PID())
	s.exec(t, "COMMIT")
	expectResponse(t, edit, <-denied, 403, "forbidden")
	s.expect(t, p, get, 403, "forbidden")
	var intact bool
	check(t, app.QueryRow(ctx, `SELECT title='first' AND revision=1 AND NOT EXISTS (SELECT FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=42`).Scan(&intact))
	if !intact {
		t.Fatal("revocation left a change or saved result")
	}
	for _, query := range []string{
		"UPDATE app.space_member SET can_read=true WHERE space_id=1 AND actor=7",
		"UPDATE app.space_member SET can_edit=true WHERE space_id=1 AND actor=7",
	} {
		_, err := app.Exec(ctx, query)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
			t.Fatalf("expected insufficient privilege for %s, got %v", query, err)
		}
	}

	s.exec(t, "UPDATE app.space_member SET can_read=true, can_edit=true WHERE space_id=1 AND actor=7")
	_, err = app.Exec(ctx, "BEGIN; SELECT FROM app.note WHERE space_id=1 AND id=42 FOR UPDATE")
	check(t, err)
	saved := startEdit()
	pgtest.AwaitSQLWhileRunning(t, s.admin, p.Process, time.Second, 5*time.Millisecond, waiting, app.PgConn().PID())
	s.exec(t, "SELECT FROM app.space_member WHERE space_id=1 AND actor=7 FOR SHARE NOWAIT")
	adminPID := s.admin.PgConn().PID()
	revoked := make(chan error, 1)
	workers.Go(func() {
		_, err := s.admin.Exec(ctx, "UPDATE app.space_member SET can_edit=false WHERE space_id=1 AND actor=7")
		revoked <- err
	})
	pgtest.AwaitSQLWhileRunning(t, app, p.Process, time.Second, 5*time.Millisecond, `
		SELECT EXISTS (SELECT FROM unnest(pg_blocking_pids($1)) AS editor(pid)
			WHERE pg_backend_pid()=ANY(pg_blocking_pids(editor.pid)))`, adminPID)
	_, err = app.Exec(ctx, "ROLLBACK")
	check(t, err)
	expectResponse(t, edit, <-saved, 200, `{"savedRevision":"2","href":"/v2/notes/42","replayed":false}`)
	check(t, <-revoked)
	s.expect(t, p, get, 200, `{"title":"second","revision":"2"}`)
	s.expect(t, p, edit, 403, "forbidden")
	s.exec(t, "UPDATE app.space_member SET can_edit=true WHERE space_id=1 AND actor=7")
	s.expect(t, p, edit, 200, `{"savedRevision":"2","href":"/v2/notes/42","replayed":true}`)
}
