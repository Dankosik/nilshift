//go:build integration

package notes

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func TestNotesAccess(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	e := setupRollbackEnv(t, ctx)
	s := ServiceContext{Notes: e.notes, Actor: 7, allowed: func() bool { return true }}
	s.Notes.SpaceID = 2
	s.Config.LocalConfig = service.LocalConfig{
		Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1600, MaxBytes: 4096, MaxConcurrent: 1,
	}
	server, err := web.New(s.Config.Server(), http.HandlerFunc(s.rename), web.WithReady(s.Ready))
	if err != nil {
		t.Fatal(err)
	}
	probe := func(path string, status int) {
		t.Helper()
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, path, http.NoBody))
		if w.Code != status {
			t.Fatalf("%s returned %d, want %d", path, w.Code, status)
		}
	}
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(&logs))
	defer slog.SetDefault(prev)
	calls := func() int64 {
		t.Helper()
		var count int64
		if err := e.observer.QueryRow(ctx, `SELECT coalesce(sum(calls), 0)::bigint FROM public.pg_stat_statements
			WHERE userid = 'notes_app'::regrole AND dbid = (SELECT oid FROM pg_database WHERE datname=current_database())`).Scan(&count); err != nil {
			t.Fatal("cannot read application statement count")
		}
		return count
	}
	probe("/readyz", 200)
	base := calls()
	stat := e.pool.Stat()
	start := time.Now()
	probe("/readyz", 200)
	elapsed := time.Since(start)
	count := calls() - base
	if count <= 0 {
		t.Fatal("ready without checking PostgreSQL")
	}
	t.Logf("warm readiness: sql=%d elapsed=%v pool_wait=%v", count, elapsed, e.pool.Stat().EmptyAcquireWaitTime()-stat.EmptyAcquireWaitTime())

	cfg := s.Config
	cfg.ImmutableSource = true
	cfg.Cache = &redis.Config{
		Address: "127.0.0.1:6380", User: "notes_display", MaxConns: 1,
		PasswordFile: "/run/probe/notes_display", CAFile: "/run/probe/ca.crt",
	}
	base = calls()
	local, err := NewServiceContext(cfg, 1, 7, s.allowed)
	if err != nil {
		t.Fatal("immutable source setup failed")
	}
	if local.Notes.source.pool != nil || !local.Ready(ctx) || postNote(t, local.get, `{"id":1}`).Code != 200 || calls() != base {
		t.Error("immutable source depended on PostgreSQL")
	}
	if err := local.Close(ctx); err != nil {
		t.Fatal("immutable source cleanup failed")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	before := e.pool.Stat()
	if err := e.notes.Check(canceled); !errors.Is(err, context.Canceled) || e.pool.Stat().CanceledAcquireCount() != before.CanceledAcquireCount() {
		t.Error("canceled check reached the pool or lost the cancellation")
	}
	func() {
		conn, err := e.pool.Acquire(ctx)
		if err != nil {
			t.Fatal("cannot occupy the only pool slot")
		}
		defer conn.Release()
		base := calls()
		before := e.pool.Stat()
		start := time.Now()
		probe("/readyz", 503)
		t.Logf("occupied pool: elapsed=%v", time.Since(start))
		if e.pool.Stat().CanceledAcquireCount() <= before.CanceledAcquireCount() || calls() != base {
			t.Fatal("probe did not time out waiting for the pool")
		}
	}()
	probe("/readyz", 200)
	for _, query := range []string{"SELECT false", "SELECT NULL::boolean", "SELECT true WHERE false"} {
		if postgres.CheckAccess(ctx, e.pool, query) == nil {
			t.Fatalf("accepted %q", query)
		}
	}
	if err := postgres.CheckAccess(ctx, e.pool, "SELECT $1::boolean", true); err != nil {
		t.Fatal("parameterized check failed")
	}
	if _, err := e.observer.Exec(ctx, "INSERT INTO app.note(space_id,id,title) VALUES($1,151,'prior')", s.Notes.SpaceID); err != nil {
		t.Fatal("cannot seed note")
	}
	const edit = `{"id":151,"expected":1,"title":"private-title-canary","op":"69912b58-5237-40fa-a464-5a262bae2eef"}`
	denied := func(state string) {
		t.Helper()
		logs.Reset()
		probe("/readyz", 503)
		probe("/livez", 200)
		if w := postNote(t, s.get, `{"id":151}`); w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"title":"prior","revision":1}` {
			t.Fatal("write refusal affected reads")
		}
		assertProblem(t, postNote(t, server.ServeHTTP, edit), 503, "unavailable")
		checkAccessDiagnostics(t, logs.String(), state)
	}
	if _, err := e.pool.Exec(ctx, "SET default_transaction_read_only=on"); err != nil {
		t.Fatal("cannot enter read-only mode")
	}
	denied("25006")
	if _, err := e.pool.Exec(ctx, "RESET default_transaction_read_only"); err != nil {
		t.Fatal("cannot restore write mode")
	}
	probe("/readyz", 200)
	if _, err := e.observer.Exec(ctx, "REVOKE INSERT ON app.edit FROM notes_app"); err != nil {
		t.Fatal("cannot revoke insert")
	}
	denied("42501")
	if _, err := e.observer.Exec(ctx, "GRANT INSERT ON app.edit TO notes_app"); err != nil {
		t.Fatal("cannot restore insert")
	}
	probe("/readyz", 200)
	if w := postNote(t, server.ServeHTTP, edit); w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"revision":2}` {
		t.Fatal("write failed after recovery")
	}
	if got, err := s.Notes.Get(ctx, 151); err != nil || got != (Note{Title: "private-title-canary", Revision: 2}) || e.pool.Stat().AcquiredConns() != 0 {
		t.Fatal("missing committed change or leaked lease")
	}
}

func checkAccessDiagnostics(t *testing.T, logs, state string) {
	t.Helper()
	for _, private := range []string{"private-title-canary", "69912b58", "app.edit", "INSERT INTO", "SELECT ", "permission denied", "read-only transaction"} {
		if strings.Contains(logs, private) {
			t.Fatalf("unsafe diagnostics for %s", state)
		}
	}
	var target, write bool
	for line := range strings.Lines(logs) {
		var event struct {
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
		}
		if json.Unmarshal([]byte(line), &event) != nil {
			t.Fatal("invalid diagnostic")
		}
		switch event.Phase {
		case "ready":
			target = event.Cause == "target" && event.Outcome == "target_rejected"
		case "write":
			write = event.Cause == state && event.Outcome == "unavailable"
		}
	}
	if !target || !write {
		t.Fatalf("expected a rejected readiness predicate and a write failure with cause %s", state)
	}
}
