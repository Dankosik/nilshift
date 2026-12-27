//go:build integration

package main_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type call struct {
	method, path, token, body, key string
	headers                        http.Header
}

func (c call) request(t *testing.T, proc replica) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), c.method, proc.url+c.path, strings.NewReader(c.body))
	check(t, err)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if c.body != "" && c.headers.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.key != "" {
		req.Header.Set("Idempotency-Key", c.key)
	}
	for k, values := range c.headers {
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	return req
}

func (s *site) expect(t *testing.T, proc replica, c call, status int, want string) {
	t.Helper()
	res := probe.SendWith(s.client, c.request(t, proc), 4096)
	expectResponse(t, c, res, status, want)
}

func expectResponse(t *testing.T, c call, res probe.HTTPResult, status int, want string) {
	t.Helper()
	check(t, res.Err)
	data := res.Body
	if res.Status != status || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("%s %s got %d cache=%q, want %d no-store", c.method, c.path, res.Status, res.Header.Get("Cache-Control"), status)
	}
	if status == 200 {
		got, expected := data, jsontext.Value(want)
		if res.Media != "application/json" || got.Canonicalize() != nil || expected.Canonicalize() != nil || string(got) != string(expected) {
			t.Fatalf("unexpected success body or media type at %s", c.path)
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
		Title  string `json:"title"`
	}
	if res.Header.Get("Content-Type") != "application/problem+json" || json.Unmarshal(data, &problem, json.RejectUnknownMembers(true)) != nil || problem.Code != want || problem.Status != status || problem.Title == "" {
		t.Fatalf("expected %d %s problem at %s", status, want, c.path)
	}
	challenge := "Bearer"
	if c.token != "" {
		challenge = `Bearer error="invalid_token"`
	}
	if status == 401 && res.Header.Get("WWW-Authenticate") != challenge {
		t.Fatal("missing Bearer challenge")
	}
	if status == 405 && res.Header.Get("Allow") != "POST" {
		t.Fatal("wrong allowed methods")
	}
	if status == 404 && problem.Title != "Not Found" {
		t.Fatal("not-found response revealed target details")
	}
}

func TestProtectedNotes(t *testing.T) {
	s := newSite(t)
	s.exec(t, `INSERT INTO app.note(space_id,id,title,revision,subtitle) VALUES
	(1,42,'first',9007199254740993,'private'),(2,42,'other',7,NULL),
	(1,43,'second',7,NULL),(1,44,'third',7,NULL),(1,9223372036854775807,'last',9223372036854775806,NULL)`)
	t.Run("startup", s.checkStartup)
	p := s.serve(t)
	alice := s.issuer.Access(t, "alice", "session", "notes-api")
	get := call{method: "GET", path: "/v2/notes/42", token: alice}
	s.expect(t, p, get, 200, `{"title":"first","revision":"9007199254740993"}`)
	rename := call{method: "POST", path: get.path + "/rename", token: alice, key: `"30000000-0000-4000-8000-0000000000AB"`, body: `{"expected":"9007199254740993","title":" exact-draft "}`}
	t.Run("admission", func(t *testing.T) { s.admission(t, p, get, rename) })
	t.Run("invalid", func(t *testing.T) { s.invalid(t, p, rename) })
	t.Run("upper_bound", func(t *testing.T) {
		c := rename
		c.path = "/v2/notes/9223372036854775807/rename"
		c.body = `{"expected":"9223372036854775806","title":"` + strings.Repeat("ж", 256) + `"}`
		s.expect(t, p, c, 200, `{"savedRevision":"9223372036854775807","href":"/v2/notes/9223372036854775807","replayed":false}`)
	})
	rename.key = `"30000000-0000-4000-8000-000000000011"`
	t.Run("replay", func(t *testing.T) {
		s.replay(t, p, get, rename)
		check(t, p.Stop())
		checkDiagnostics(t, p, alice, rename.key, "write", "conflict", 409, "version_conflict")
	})
	t.Run("commit", func(t *testing.T) { s.commitLoss(t, rename) })
}

func (s *site) checkStartup(t *testing.T) {
	refuse := func(cause string) {
		t.Helper()
		proc := s.start(t)
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		if err := proc.WaitContext(ctx); err == nil || ctx.Err() != nil || !strings.Contains(proc.Stderr(), "cause="+cause) {
			t.Fatalf("expected startup failure %s", cause)
		}
	}
	s.issuer.Down(true)
	defer s.issuer.Down(false)
	refuse("trust_unavailable")
	s.issuer.Down(false)
	s.exec(t, "REVOKE UPDATE (lock_anchor) ON app.space_member FROM notes_app")
	defer s.exec(t, "GRANT UPDATE (lock_anchor) ON app.space_member TO notes_app")
	refuse("postgres_target")
}

func (s *site) admission(t *testing.T, p replica, get, rename call) {
	invalid := call{method: "POST", path: rename.path, body: "{", key: "bad"}
	s.expect(t, p, invalid, 401, "unauthorized")
	s.expect(t, p, call{method: "POST", path: rename.path, body: "{"}, 401, "unauthorized")
	invalid.token = s.issuer.SignID(t, map[string]any{"sub": "alice"})
	s.expect(t, p, invalid, 401, "unauthorized")
	invalid.token = s.issuer.SignAccess(t, map[string]any{"sub": "alice", "scope": "notes.read"})
	get.token = invalid.token
	s.expect(t, p, get, 200, `{"title":"first","revision":"9007199254740993"}`)
	s.expect(t, p, invalid, 403, "forbidden")
	s.expect(t, p, call{method: "POST", path: rename.path, token: invalid.token}, 403, "forbidden")
	s.expect(t, p, call{method: "POST", path: rename.path, token: invalid.token, key: rename.key, body: rename.body}, 403, "forbidden")
	invalid.token = rename.token
	s.expect(t, p, invalid, 400, "invalid_request")
	s.expect(t, p, call{method: "POST", path: rename.path, token: rename.token, key: rename.key, body: "{"}, 400, "invalid_request")
	s.expect(t, p, call{method: "GET", path: rename.path, token: rename.token}, 405, "method_not_allowed")
	for _, route := range []string{"get", "display", "rename"} {
		s.expect(t, p, call{method: "POST", path: "/v1/notes/" + route, token: rename.token, body: `{"id":42}`}, 404, "not_found")
	}
	for _, subject := range []string{"unknown", "reader"} {
		get.token = s.issuer.Access(t, subject, "session", "notes-api")
		rename.token = get.token
		if subject == "unknown" {
			s.expect(t, p, get, 403, "forbidden")
		} else {
			s.expect(t, p, get, 200, `{"title":"first","revision":"9007199254740993"}`)
		}
		s.expect(t, p, rename, 403, "forbidden")
	}
	get.token = s.issuer.Access(t, "eve", "session", "notes-api")
	s.expect(t, p, get, 200, `{"title":"other","revision":"7"}`)
}

func (s *site) invalid(t *testing.T, p replica, rename call) {
	bad := func(c call) { t.Helper(); s.expect(t, p, c, 400, "invalid_request") }
	for _, id := range []string{"0", "-1", "+1", "042", "9223372036854775808"} {
		c := rename
		c.path = "/v2/notes/" + id + "/rename"
		bad(c)
		bad(call{method: "GET", path: "/v2/notes/" + id, token: c.token})
	}
	get := call{method: "GET", path: "/v2/notes/42", token: rename.token, body: "{}"}
	bad(get)
	get.body = ""
	get.key = rename.key
	bad(get)
	get.key = ""
	get.path += "?actor=7"
	bad(get)
	c := rename
	c.path += "?space=1"
	bad(c)
	for _, key := range []string{"", "30000000-0000-4000-8000-000000000001", `"00000000-0000-0000-0000-000000000000"`, `"bad"`} {
		c = rename
		c.key = key
		bad(c)
	}
	for _, name := range []string{"Idempotency-Key", "If-Match", "If-None-Match", "If-Unmodified-Since", "If-Modified-Since", "If-Range"} {
		c = rename
		c.headers = http.Header{name: {rename.key}}
		bad(c)
	}
	for _, body := range []string{
		"null", "{", rename.body + "{}", `{"expected":"9007199254740993","title":"draft","actor":7}`,
		`{"expected":"9007199254740993","title":"a","title":"b"}`, `{"expected":"1","expected":"9007199254740993","title":"a"}`,
		`{"expected":"9007199254740993","title":null}`, `{"expected":"9007199254740993"}`, `{"expected":null,"title":"a"}`, `{"title":"a"}`,
		`{"expected":9007199254740993,"title":"draft"}`,
	} {
		c = rename
		c.body = body
		bad(c)
	}
	for _, base := range []string{"0", "-1", "09007199254740993", "+9007199254740993", "9223372036854775807", "9223372036854775808"} {
		c = rename
		c.body = strings.Replace(rename.body, "9007199254740993", base, 1)
		bad(c)
	}
	for _, title := range []string{"", `a\u0000b`, "\xff", strings.Repeat("ж", 257)} {
		c = rename
		c.body = strings.Replace(rename.body, " exact-draft ", title, 1)
		bad(c)
	}
	c = rename
	c.headers = http.Header{"Content-Type": {"text/plain"}}
	s.expect(t, p, c, 415, "unsupported_media_type")
	c = rename
	c.body += strings.Repeat(" ", 4096)
	s.expect(t, p, c, 413, "too_large")
	var intact bool
	check(t, s.admin.QueryRow(t.Context(), `SELECT revision=9007199254740993 AND title='first' AND NOT EXISTS(SELECT FROM app.edit) FROM app.note WHERE space_id=1 AND id=42`).Scan(&intact))
	if !intact {
		t.Fatal("invalid request changed storage")
	}
}

func (s *site) replay(t *testing.T, p replica, get, rename call) {
	const receipt = `{"savedRevision":"9007199254740994","href":"/v2/notes/42","replayed":true}`
	s.expect(t, p, rename, 200, `{"savedRevision":"9007199254740994","href":"/v2/notes/42","replayed":false}`)
	s.expect(t, p, get, 200, `{"title":" exact-draft ","revision":"9007199254740994"}`)
	rename.token = s.issuer.Access(t, "alice", "new-session", "notes-api")
	s.expect(t, p, rename, 200, receipt)
	other := rename
	other.token = s.issuer.Access(t, "bob", "session", "notes-api")
	s.expect(t, p, other, 409, "version_conflict")
	other = rename
	other.path = "/v2/notes/43/rename"
	s.expect(t, p, other, 422, "idempotency_payload_mismatch")
	other.path = "/v2/notes/45/rename"
	s.expect(t, p, other, 404, "not_found")
	other = rename
	other.body = `{"title":"exact-draft","expected":"9007199254740993"}`
	s.expect(t, p, other, 422, "idempotency_payload_mismatch")
	s.exec(t, "UPDATE app.space_member SET can_edit=false WHERE actor=7 AND space_id=1")
	s.expect(t, p, rename, 403, "forbidden")
	s.expect(t, p, other, 403, "forbidden")
	s.exec(t, "UPDATE app.space_member SET can_read=false WHERE actor=7 AND space_id=1")
	s.expect(t, p, get, 403, "forbidden")
	s.exec(t, "UPDATE app.space_member SET can_read=true,can_edit=true WHERE actor=7 AND space_id=1")
	s.expect(t, p, rename, 200, receipt)
	s.exec(t, "DELETE FROM app.note WHERE space_id=1 AND id=42")
	other.path = "/v2/notes/43/rename"
	s.expect(t, p, other, 404, "not_found")
	s.expect(t, p, get, 404, "not_found")
}

func (s *site) commitLoss(t *testing.T, c call) {
	gate := s.cluster.Gate(t, "notes_app")
	s.config.Postgres = gate.Config
	p := s.serve(t)
	c.path = "/v2/notes/44/rename"
	c.body = `{"title":" exact-draft ","expected":"7"}`
	c.key = `"30000000-0000-4000-8000-000000000099"`
	s.exec(t, "BEGIN; LOCK TABLE app.note IN ACCESS EXCLUSIVE MODE")
	s.expect(t, p, c, 503, "unavailable")
	s.exec(t, "ROLLBACK")
	s.exec(t, `CREATE FUNCTION app.abort_edit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
  RAISE EXCEPTION 'serialization failure' USING ERRCODE = '40001';
 END;
 $$;
 CREATE CONSTRAINT TRIGGER abort_edit AFTER INSERT ON app.edit DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION app.abort_edit()`)
	s.expect(t, p, c, 503, "unavailable")
	s.exec(t, "DROP TRIGGER abort_edit ON app.edit; DROP FUNCTION app.abort_edit()")
	s.exec(t, `CREATE FUNCTION app.hold_edit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
  PERFORM pg_advisory_xact_lock(451);
  RETURN NEW;
 END;
 $$;
 CREATE CONSTRAINT TRIGGER hold_edit AFTER INSERT ON app.edit DEFERRABLE INITIALLY DEFERRED
 FOR EACH ROW EXECUTE FUNCTION app.hold_edit();
 SELECT pg_advisory_lock(451)`)
	req := c.request(t, p)
	response := make(chan probe.HTTPResult, 1)
	go func() {
		defer close(response)
		response <- probe.SendWith(s.client, req, 4096)
	}()
	defer func() {
		gate.Drop()
		<-response
	}()
	pgtest.AwaitSQLWhileRunning(t, s.admin, p.Process, 2*time.Second, 5*time.Millisecond,
		`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='notes_app' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)) AND query ILIKE 'commit%')`)
	gate.Hold()
	s.exec(t, "SELECT pg_advisory_unlock(451)")
	gate.Wait(t)
	var saved bool
	check(t, s.admin.QueryRow(t.Context(), `SELECT revision=8 AND (SELECT count(*)=1 FROM app.edit WHERE note_id=44) FROM app.note WHERE space_id=1 AND id=44`).Scan(&saved))
	if !saved {
		t.Fatal("commit reply withheld without a durable edit")
	}
	gate.Drop()
	expectResponse(t, c, <-response, 500, "outcome_unknown")
	check(t, p.Stop())
	checkDiagnostics(t, p, c.token, c.key, "commit", "aborted", 503, "unavailable")
	checkDiagnostics(t, p, c.token, c.key, "commit", "outcome_unknown", 500, "outcome_unknown")
}

func checkDiagnostics(t *testing.T, p replica, token, key, phase, outcome string, status int, code string) {
	t.Helper()
	logs := p.Output()
	for _, secret := range []string{token, strings.Trim(key, `"`), "exact-draft", probe.Marker} {
		if strings.Contains(logs, secret) {
			t.Fatal("sensitive value in process output")
		}
	}
	var db, wire bool
	for line := range strings.Lines(logs) {
		var e struct {
			Message string `json:"msg"`
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Status  int    `json:"status"`
			Code    string `json:"code"`
		}
		if json.Unmarshal([]byte(line), &e) != nil {
			continue
		}
		db = db || e.Message == "notes postgres" && e.Phase == phase && e.Outcome == outcome
		wire = wire || e.Message == "http request" && e.Status == status && e.Code == code
	}
	if !db || !wire {
		t.Fatalf("missing %s/%s database or %d/%s HTTP diagnostic", phase, outcome, status, code)
	}
}
