//go:build integration

package integration_test

import (
	"bufio"
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
)

const (
	reassignPath = "/v1/tickets/42/reassign"
	assignB      = `{"assigneeId":"` + tickettest.B + `","expectedRevision":"17"}`
	assignC      = `{"assigneeId":"` + tickettest.C + `","expectedRevision":"18"}`
	keyC         = `"019a0000-0000-7000-8000-000000000002"`
)

func TestReassignTicket(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	tickettest.SeedAssignments(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, false)
	url := base + reassignPath
	token := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign")
	exporter := site.Token(t, tickettest.Subject, "exporter", apiScopes+" tickets.reassign")
	apiSend(t, site, apiRequest(t, url, "", "{"), 401, "unauthorized")
	for _, denied := range []string{exporter, site.Token(t, tickettest.U7Subject, "missing", apiScopes)} {
		apiSend(t, site, apiRequest(t, url, denied, "{", apiKey), 403, "forbidden")
		rejectBeforeBody(t, site, base, denied)
	}
	apiSend(t, site, apiRequest(t, base+apiExports, token, "{", apiKey), 403, "forbidden")
	other, _ := site.Start(t, tickettest.OtherTenantID, true)
	apiSend(t, site, apiRequest(t, other+reassignPath, token, assignB, apiKey), 403, "forbidden")
	for _, keys := range [][]string{nil, {apiKey, apiKey}, {strings.Trim(apiKey, `"`)}} {
		apiSend(t, site, apiRequest(t, url, token, assignB, keys...), 400, "invalid_request")
	}
	for _, body := range []string{
		strings.Replace(assignB, `"17"`, `17`, 1),
		strings.Replace(assignB, `"17"`, `"017"`, 1),
		strings.Replace(assignB, `"17"`, `"9223372036854775807"`, 1),
		strings.Replace(assignB, tickettest.B, "invalid", 1),
		strings.Replace(assignB, "{", `{"actorId":"`+tickettest.C+`",`, 1),
		strings.Replace(assignB, "{", `{"intermediaryPeer":"portal",`, 1),
	} {
		apiSend(t, site, apiRequest(t, url, token, body, apiKey), 400, "invalid_request")
	}
	apiSend(t, site, apiRequest(t, url+"?tenant=other", token, assignB, apiKey), 400, "invalid_request")
	apiSend(t, site, apiRequest(t, url, token, strings.Replace(assignB, tickettest.B, tickettest.A, 1), apiKey), 409, "assignee_unchanged")
	apiSend(t, site, apiRequest(t, url, token, strings.Replace(assignB, tickettest.B, tickettest.TenantID, 1), apiKey), 403, "forbidden")
	legacy := base + "/v1/tickets/1/reassign"
	apiSend(t, site, apiRequest(t, legacy, token, strings.Replace(assignB, "17", "1", 1), apiKey), 409, "conflict")
	checkAssignments(t, site, tickettest.A, 17, 0)
	first := func() {
		checkChange(t, apiSend(t, site, apiRequest(t, url, token, assignB, apiKey), 200, ""), tickettest.B, "18")
	}
	first()
	checkAssignments(t, site, tickettest.B, 18, 1)
	first()
	apiSend(t, site, apiRequest(t, url, token, assignB, keyC), 409, "version_conflict")
	apiSend(t, site, apiRequest(t, url, token, assignC, apiKey), 422, "idempotency_payload_mismatch")
	apiSend(t, site, apiRequest(t, legacy, token, assignB, apiKey), 422, "idempotency_payload_mismatch")
	apiSend(t, site, apiRequest(t, base+"/v1/tickets/999/reassign", token, assignB, apiKey), 404, "not_found")
	checkChange(t, apiSend(t, site, apiRequest(t, url, token, assignC, keyC), 200, ""), tickettest.C, "19")
	mutateAssignment(t, site, `UPDATE app.ticket_members SET active=false WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.B)
	first()
	mutateAssignment(t, site, `UPDATE app.ticket_members SET can_reassign=false WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.U7)
	for _, body := range []string{assignB, assignC} {
		apiSend(t, site, apiRequest(t, url, token, body, apiKey), 403, "forbidden")
	}
	mutateAssignment(t, site, `UPDATE app.ticket_members SET can_reassign=true WHERE tenant_id=$1 AND user_id=$2`, tickettest.TenantID, tickettest.U7)
	first()
	checkAssignments(t, site, tickettest.C, 19, 2)
}

func mutateAssignment(t *testing.T, site *apiFixture, query string, args ...any) {
	t.Helper()
	_, err := site.Admin.Exec(t.Context(), query, args...)
	tickettest.Check(t, err)
}

func checkAssignments(t *testing.T, site *apiFixture, assignee string, revision int64, count int) {
	t.Helper()
	var current string
	var rev int64
	var receipts, changes, verified int
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT assignee_id,revision,
		(SELECT count(*) FROM app.request_receipt),
		(SELECT count(*) FROM app.ticket_assignment_change),
		(SELECT count(*) FROM app.ticket_assignment_change h
		 WHERE tenant_id=$1 AND ticket_id=42 AND actor_id=$2
		   AND intermediary_peer IS NULL AND intermediary_client_id IS NULL
		   AND (revision=18 AND previous_assignee_id=$3 AND new_assignee_id=$4
		     OR revision=19 AND previous_assignee_id=$4 AND new_assignee_id=$5))
		FROM app.tickets WHERE tenant_id=$1 AND ticket_id=42`, tickettest.TenantID, tickettest.U7, tickettest.A, tickettest.B, tickettest.C).
		Scan(&current, &rev, &receipts, &changes, &verified))
	if current != assignee || rev != revision || receipts != count || changes != count || verified != count {
		t.Fatalf("got %s at %d, receipts=%d facts=%d verified=%d, want %s at %d and %d each", current, rev, receipts, changes, verified, assignee, revision, count)
	}
}

func TestReassignRecovery(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	tickettest.SeedAssignments(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, true)
	token := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign")
	send := func(status int, code string) probe.HTTPResult {
		t.Helper()
		return apiSend(t, site, apiRequest(t, base+reassignPath, token, assignB, apiKey), status, code)
	}
	checkReady := func(want int) {
		t.Helper()
		got := probe.SendWith(site.Client, apiRequest(t, base+"/readyz", "", ""), 4096)
		if got.Err != nil || got.Status != want {
			t.Fatalf("readyz: got %d %v, want %d", got.Status, got.Err, want)
		}
	}
	mutateAssignment(t, site, "REVOKE INSERT (actor_id) ON app.ticket_assignment_change FROM tickets_app")
	checkReady(503)
	send(503, "dependency_unavailable")
	checkAssignments(t, site, tickettest.A, 17, 0)
	mutateAssignment(t, site, "GRANT INSERT (actor_id) ON app.ticket_assignment_change TO tickets_app")
	checkReady(200)
	checkChange(t, send(200, ""), tickettest.B, "18")
	mutateAssignment(t, site, "UPDATE app.request_receipt SET response_version=2")
	send(500, "outcome_unknown")
	checkAssignments(t, site, tickettest.B, 18, 1)
}

func TestReassignRevocation(t *testing.T) {
	db := tickettest.Start(t)
	site := newAPI(t, db)
	tickettest.SeedAssignments(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, true)
	token := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign")
	ctx := t.Context()
	actorDB := tickettest.Connect(t, db.AdminDSN("tickets"))
	targetDB := tickettest.Connect(t, db.AdminDSN("tickets"))
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	start := func() <-chan probe.HTTPResult {
		req := apiRequest(t, base+reassignPath, token, assignB, apiKey)
		reply := make(chan probe.HTTPResult, 1)
		wg.Go(func() { reply <- probe.SendWith(site.Client, req, 4096) })
		pgtest.AwaitSQL(t, site.Admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='tickets_app' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
		return reply
	}
	const revoke = `UPDATE app.ticket_members SET can_reassign=false WHERE tenant_id=$1 AND user_id=$2`
	const deactivate = `UPDATE app.ticket_members SET active=false WHERE tenant_id=$1 AND user_id=$2`
	for _, step := range []struct{ query, user string }{{revoke, tickettest.U7}, {deactivate, tickettest.B}} {
		mutateAssignment(t, site, "BEGIN")
		mutateAssignment(t, site, step.query, tickettest.TenantID, step.user)
		reply := start()
		mutateAssignment(t, site, "COMMIT")
		apiCheck(t, <-reply, 403, "forbidden")
		checkAssignments(t, site, tickettest.A, 17, 0)
		mutateAssignment(t, site, `UPDATE app.ticket_members SET active=true,can_reassign=(user_id=$2)
			WHERE tenant_id=$1 AND user_id=$3`, tickettest.TenantID, tickettest.U7, step.user)
	}
	mutateAssignment(t, site, "BEGIN; LOCK TABLE app.ticket_assignment_change IN SHARE MODE")
	reply := start()
	revoked := make(chan error, 2)
	actorPID, targetPID := actorDB.PgConn().PID(), targetDB.PgConn().PID()
	wg.Go(func() { _, err := actorDB.Exec(ctx, revoke, tickettest.TenantID, tickettest.U7); revoked <- err })
	wg.Go(func() { _, err := targetDB.Exec(ctx, deactivate, tickettest.TenantID, tickettest.B); revoked <- err })
	pgtest.AwaitSQL(t, site.Admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='tickets_app'
		AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
		AND pid=ANY(pg_blocking_pids($1)) AND pid=ANY(pg_blocking_pids($2)))`, actorPID, targetPID)
	mutateAssignment(t, site, "COMMIT")
	got := <-reply
	apiCheck(t, got, 200, "")
	checkChange(t, got, tickettest.B, "18")
	tickettest.Check(t, <-revoked)
	tickettest.Check(t, <-revoked)
	checkAssignments(t, site, tickettest.B, 18, 1)
}

func checkChange(t *testing.T, got probe.HTTPResult, assignee, revision string) {
	t.Helper()
	var body map[string]string
	tickettest.Check(t, json.Unmarshal(got.Body, &body))
	if got.Media != "application/json" || len(body) != 3 || body["ticketId"] != "42" || body["assigneeId"] != assignee || body["revision"] != revision {
		t.Fatalf("unexpected reassignment: %s", got.Body)
	}
}

func rejectBeforeBody(t *testing.T, site *apiFixture, base, token string) {
	t.Helper()
	host := strings.TrimPrefix(base, "https://")
	transport, ok := site.Client.Transport.(*http.Transport)
	if !ok {
		t.Fatal("expected a TLS transport")
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", host, transport.TLSClientConfig)
	tickettest.Check(t, err)
	defer conn.Close()
	tickettest.Check(t, conn.SetDeadline(time.Now().Add(time.Second)))
	_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nIdempotency-Key: %s\r\nContent-Type: application/json\r\nContent-Length: 42\r\n\r\n", reassignPath, host, token, apiKey)
	tickettest.Check(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	tickettest.Check(t, err)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || !resp.Close {
		t.Fatalf("expected early rejection and close, got %s, close=%v", resp.Status, resp.Close)
	}
}
