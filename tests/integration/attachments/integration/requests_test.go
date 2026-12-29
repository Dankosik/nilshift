//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func (r *replica) invalidRequests(t *testing.T) {
	key := uuid.New().String()
	req := r.post(t, "", r.ticket, key, "{")
	if got := r.send(t, req, 401, "unauthorized"); got.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("missing challenge")
	}
	req = r.post(t, "", r.ticket, key, "{")
	req.Header.Set("Authorization", "Bearer "+r.issuer.SignAccess(t, map[string]any{"sub": "author", "scope": "attachments.access"}))
	r.send(t, req, 403, "forbidden")
	req = r.post(t, "author", r.ticket, key, file)
	req.Header.Set("Content-Type", "text/plain")
	r.send(t, req, 415, "unsupported_media_type")
	r.send(t, r.post(t, "author", r.ticket, key, strings.Repeat(" ", 4097)), 413, "too_large")
	r.send(t, r.post(t, "author", r.ticket, key, strings.Replace(file, `"size":3`, `"size":1048577`, 1)), 413, "too_large")
	for _, body := range []string{
		`{}`, file + file, strings.Replace(file, "filename", "Filename", 1),
		strings.Replace(file, "fixture.txt", " ", 1), strings.Replace(file, "fixture.txt", `bad\u0000`, 1),
		strings.Replace(file, `"size":3`, `"size":3,"size":4`, 1), strings.Replace(file, `"size":3`, `"size":0`, 1),
		strings.Replace(file, `"size":3`, `"size":-1`, 1), strings.Replace(file, "ungW", "", 1),
		strings.Replace(file, "ungW", "ung_", 1), strings.Replace(file, "Fa0=", "Fa1=", 1), strings.Replace(file, "Fa0=", "Fa0A", 1),
	} {
		r.send(t, r.post(t, "author", r.ticket, key, body), 400, "invalid_request")
	}
	r.count(t, 0)
	r.send(t, r.post(t, "author", r.ticket, key, file), 201, "")
	r.count(t, 1)
}

func (r *replica) scopes(t *testing.T) {
	key := uuid.New().String()
	first := r.send(t, r.post(t, "author", r.ticket, key, file), 201, "")
	path := first.Header.Get("Location")
	for _, body := range []string{strings.Replace(file, "fixture", "other", 1), strings.Replace(file, "ungW", "angW", 1)} {
		r.send(t, r.post(t, "author", r.ticket, key, body), 422, "idempotency_payload_mismatch")
	}
	for _, subject := range []string{"staff", "other", "foreign"} {
		r.send(t, r.request(t, subject, http.MethodGet, path, ""), 404, "not_found")
	}
	for _, c := range []struct {
		subject, ticket string
		status          int
		code            string
	}{
		{"other", r.ticket, 404, "not_found"},
		{"staff", r.ticket, 404, "not_found"},
		{"foreign", r.second, 404, "not_found"},
		{"other", r.other, 201, ""},
		{"foreign", r.ticket, 201, ""},
	} {
		var read atomic.Bool
		trace := &httptrace.ClientTrace{Got100Continue: func() { read.Store(true) }}
		req := r.post(t, c.subject, c.ticket, key, file)
		req.Header.Set("Expect", "100-continue")
		got := r.send(t, req.WithContext(httptrace.WithClientTrace(t.Context(), trace)), c.status, c.code)
		if read.Load() != (c.status == 201) {
			t.Fatalf("body read for %s: %v", c.subject, read.Load())
		}
		if c.status == 201 && path == got.Header.Get("Location") {
			t.Fatal("shared receipt across scopes")
		}
	}
	r.count(t, 3)
}

func (r *replica) lostReply(t *testing.T) {
	key := uuid.New().String()
	req := r.post(t, "author", r.ticket, key, file)
	transport, valid := r.client.Transport.(*http.Transport)
	if !valid {
		t.Fatal("missing TLS transport")
	}
	d := tls.Dialer{Config: transport.TLSClientConfig}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := d.DialContext(ctx, "tcp", req.URL.Host)
	check(t, err)
	defer func() { _ = conn.Close() }()
	check(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	check(t, req.Write(conn))
	pgtest.AwaitSQL(t, r.admin, 5*time.Second, 10*time.Millisecond,
		"SELECT EXISTS(SELECT FROM app.request_receipt WHERE idempotency_key=$1)", key)
	check(t, conn.Close())
	res := r.send(t, r.post(t, "author", r.ticket, key, file), 201, "")
	var created api.Created
	check(t, json.Unmarshal(res.Body, &created))
	var ok bool
	check(t, r.admin.QueryRow(t.Context(), `SELECT upload_id=$1 AND expires_at=$2 AND expires_at-created_at=interval '15 minutes'
 AND display_name='fixture.txt' AND expected_size=3 AND expected_sha256=sha256('abc'::bytea)
 AND object_key LIKE 'attachments/'||tenant_id::text||'/%' AND strpos(object_key,'fixture')=0
 FROM app.attachment_upload`, created.UploadID, created.ExpiresAt).Scan(&ok))
	if !ok {
		t.Fatal("lost response did not recover original binding")
	}
	r.count(t, 1)
}

func (r *replica) pending(t *testing.T, req *http.Request) <-chan probe.HTTPResult {
	t.Helper()
	ch := make(chan probe.HTTPResult, 1)
	go func() { defer close(ch); ch <- probe.SendWith(r.client, req, 4096) }()
	t.Cleanup(func() { <-ch })
	return ch
}

func (r *replica) concurrent(t *testing.T) {
	ctx := t.Context()
	key := uuid.New().String()
	tx, err := r.admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.request_receipt IN SHARE MODE")
	check(t, err)
	a := r.pending(t, r.post(t, "author", r.ticket, key, file))
	b := r.pending(t, r.post(t, "author", r.ticket, key, file))
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	pgtest.AwaitSQL(t, observer, 3*time.Second, 5*time.Millisecond, `SELECT count(*)=2 FROM pg_locks
 WHERE relation='app.request_receipt'::regclass AND NOT granted AND mode='RowExclusiveLock'`)
	check(t, tx.Commit(ctx))
	first, second := <-a, <-b
	if first.Status != 201 || second.Status != 201 || string(first.Body) != string(second.Body) || first.Header.Get("Location") == "" {
		t.Fatalf("competing creates: %d %d %v %v", first.Status, second.Status, first.Err, second.Err)
	}
	r.count(t, 1)
}

func (r *replica) lockTimeout(t *testing.T) {
	ctx := t.Context()
	key := uuid.New().String()
	tx, err := r.admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.request_receipt IN SHARE MODE")
	check(t, err)
	got := probe.SendWith(r.client, r.post(t, "author", r.ticket, key, file), 4096)
	check(t, got.Err)
	var p api.Problem
	check(t, json.Unmarshal(got.Body, &p))
	unavailable := got.Status == 503 && p.Code == "dependency_unavailable"
	timedOut := got.Status == 504 && p.Code == "timeout"
	if !unavailable && !timedOut {
		t.Fatalf("receipt lock timeout: %d %s", got.Status, got.Body)
	}
	check(t, postgres.Rollback(ctx, tx))
	r.count(t, 0)
	r.send(t, r.post(t, "author", r.ticket, key, file), 201, "")
}

func (r *replica) revoke(t *testing.T) {
	ctx := t.Context()
	key := uuid.New().String()
	tx, err := r.admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "UPDATE app.ticket_member SET active=false WHERE ticket_id=$1", r.second)
	check(t, err)
	req := r.pending(t, r.post(t, "author", r.second, key, file))
	observer := connect(t, r.cluster.AdminDSN("attachments"))
	pgtest.AwaitSQL(t, observer, 3*time.Second, 5*time.Millisecond, `SELECT EXISTS(SELECT FROM pg_stat_activity
 WHERE usename='attachments_app' AND $1::bigint=ANY(pg_blocking_pids(pid)))`, int64(r.admin.PgConn().PID()))
	check(t, tx.Commit(ctx))
	got := <-req
	if got.Status != 404 {
		t.Fatalf("request after revocation: %d %v", got.Status, got.Err)
	}
	r.count(t, 0)
	r.exec(t, "UPDATE app.ticket_member SET active=true WHERE ticket_id=$1", r.second)
	r.send(t, r.post(t, "author", r.second, key, file), 201, "")
}
