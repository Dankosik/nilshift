//go:build integration

package adoption_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const museumHistory = "f18e3190-921c-4066-8963-2785bc427763"

func (m *museumLab) readerConfig(t *testing.T) map[string]any {
	pg := m.db.Config("museum_reader")
	pg.LockTimeoutMillis = 1400
	pg.StatementTimeoutMillis = 1600
	cfg := m.config(t, pg)
	cfg["History"] = museumHistory
	return cfg
}

func (m *museumLab) async(ctx context.Context, url string) <-chan probe.HTTPResult {
	out := make(chan probe.HTTPResult, 1)
	go func() { out <- m.send(ctx, url, "", "", "") }()
	return out
}

func (m *museumLab) display(t *testing.T) {
	ctx := t.Context()
	cfg := m.readerConfig(t)
	delete(cfg, "History")
	bad := startHostProc(t, hostProcConfig{dir: m.dir}, m.bin+"/display", "-f", m.configFile(t, cfg))
	badCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if bad.WaitContext(badCtx) == nil || !strings.Contains(bad.Output(), "History") {
		t.Fatalf("missing source history: %s", bad.Output())
	}
	base := m.serve(t, "display", m.readerConfig(t))
	m.exec(t, "ALTER VIEW app.cards RENAME COLUMN title TO headline")
	m.expect(t, m.send(ctx, base+"/readyz", "", "", ""), http.StatusServiceUnavailable, "unavailable")
	m.exec(t, "ALTER VIEW app.cards RENAME COLUMN headline TO title")
	m.expect(t, m.send(ctx, base+"/readyz", "", "", ""), http.StatusOK, "")
	m.exec(t, "GRANT SELECT ON app.contacts TO museum_reader")
	m.expect(t, m.send(ctx, base+"/readyz", "", "", ""), 503, "unavailable")
	excess := startHostProc(t, hostProcConfig{dir: m.dir}, m.bin+"/display", "-f", m.configFile(t, m.readerConfig(t)))
	startup, stopStartup := context.WithTimeout(ctx, 8*time.Second)
	defer stopStartup()
	if excess.WaitContext(startup) == nil || !strings.Contains(excess.Output(), "phase=startup outcome=failed cause=postgres_target") {
		t.Fatalf("reader with access to private contacts: %s", excess.Output())
	}
	m.exec(t, "REVOKE SELECT ON app.contacts FROM museum_reader")
	m.expect(t, m.send(ctx, base+"/readyz", "", "", ""), 200, "")
	url := base + cardPath
	m.expect(t, m.send(ctx, base+reviewPath, "", "", ""), http.StatusNotFound, "not_found")
	m.expect(t, m.send(ctx, m.first+cardPath, "", "", ""), 401, "unauthorized")
	m.expect(t, m.send(ctx, strings.Replace(url, museumID, editorID, 1), "", "", ""), 404, "not_found")
	m.exec(t, `CREATE EXTENSION pg_stat_statements;
 CREATE FUNCTION public.hold_title(text) RETURNS text LANGUAGE plpgsql STABLE AS $$
 BEGIN PERFORM pg_advisory_xact_lock_shared(332); RETURN $1; END $$;
 GRANT USAGE ON SCHEMA public TO museum_reader, museum_migrator;
 SET ROLE museum_migrator;
 CREATE OR REPLACE VIEW app.cards WITH (security_barrier=true) AS
 SELECT t.museum,t.exhibition,t.locale,public.hold_title(t.title) AS title
 FROM app.titles t JOIN app.exhibitions e ON (e.museum,e.id)=(t.museum,t.exhibition)
 WHERE e.published;
 RESET ROLE;
 SELECT pg_stat_statements_reset();
 SELECT pg_advisory_lock(332);`)
	waitBlocked := func() {
		t.Helper()
		pgtest.AwaitSQL(t, m.admin, 3*time.Second, 5*time.Millisecond, `SELECT count(*)=1 FROM pg_stat_activity WHERE usename='museum_reader' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`)
	}
	firstCtx, stop := context.WithCancel(ctx)
	defer stop()
	first := m.async(firstCtx, url)
	waitBlocked()
	m.expect(t, m.send(ctx, strings.TrimSuffix(url, "en")+"fr", "", "", ""), 503, "unavailable")
	others := make(chan probe.HTTPResult, 3)
	for range 3 {
		go func() { others <- m.send(ctx, url, "", "", "") }()
	}
	m.expect(t, <-others, 503, "unavailable")
	stop()
	if !errors.Is((<-first).Err, context.Canceled) {
		t.Fatal("cancelled subscriber got a response")
	}
	m.expect(t, m.send(ctx, url, "", "", ""), 503, "unavailable")
	m.exec(t, "SELECT pg_advisory_unlock(332)")
	for range 2 {
		card := <-others
		m.expect(t, card, 200, "")
		if string(card.Body) != `{"title":"Gold"}` {
			t.Fatalf("wrong card %s", card.Body)
		}
	}
	var loads int
	check(t, m.admin.QueryRow(ctx, `SELECT coalesce(sum(calls),0) FROM pg_stat_statements WHERE userid='museum_reader'::regrole AND query LIKE 'SELECT title FROM app.cards%'`).Scan(&loads))
	if loads != 1 {
		t.Fatalf("got %d projection loads", loads)
	}
	m.exec(t, "SELECT pg_advisory_lock(332)")
	second := m.async(ctx, url)
	waitBlocked()
	m.exec(t, "UPDATE app.exhibitions SET published=false")
	m.exec(t, "SELECT pg_advisory_unlock(332)")
	denied := <-second
	m.expect(t, denied, 404, "not_found")
	if strings.Contains(string(denied.Body), "Gold") {
		t.Fatal("revoked card leaked")
	}
	m.exec(t, "UPDATE app.exhibitions SET published=true")
	m.expect(t, m.send(ctx, url, "", "", ""), 200, "")
}
