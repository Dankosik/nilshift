//go:build integration

package integration_test

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
)

const ticketReadScopes = "tickets.read tickets.history.read"

func TestTicketReads(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	seedAssignmentHistory(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, true)
	current := base + "/v1/tickets/42"
	operator := site.Token(t, tickettest.U7Subject, "operator", ticketReadScopes)
	reader := site.Token(t, "a", "reader", ticketReadScopes)
	checkChange(t, apiSend(t, site, apiRequest(t, current, reader, ""), 200, ""), tickettest.C, "21")
	legacy := apiSend(t, site, apiRequest(t, base+"/v1/tickets/1", operator, ""), 200, "")
	var fields map[string]any
	tickettest.Check(t, json.Unmarshal(legacy.Body, &fields))
	if assigned, present := fields["assigneeId"]; !present || assigned != nil || len(fields) != 3 ||
		fields["revision"] != "1" || fields["ticketId"] != "1" {
		t.Fatalf("unexpected legacy ticket: %s", legacy.Body)
	}
	history := current + "/assignment-history"
	auditor := site.Token(t, "b", "auditor", ticketReadScopes)
	changes := readHistory(t, site, history, auditor, 2, "")
	first, second := changes.Changes[0], changes.Changes[1]
	var at time.Time
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT recorded_at FROM app.ticket_assignment_change
		WHERE tenant_id=$1 AND ticket_id=42 AND revision=18`, tickettest.TenantID).Scan(&at))
	if first.Revision != "18" || first.ActorID != tickettest.U7 || first.PreviousAssigneeID != tickettest.A ||
		first.NewAssigneeID != tickettest.B || !first.RecordedAt.Equal(at) || first.Intermediary == nil ||
		first.Intermediary.Peer != "portal" || first.Intermediary.ClientID != "portal-client" ||
		second.Revision != "20" || second.ActorID != tickettest.U7 || second.PreviousAssigneeID != tickettest.B ||
		second.NewAssigneeID != tickettest.C || second.RecordedAt.IsZero() || second.Intermediary != nil {
		t.Fatalf("unexpected assignment history: %+v", changes)
	}
	tail := readHistory(t, site, history+"?afterRevision=18", operator, 1, "")
	if tail.Changes[0].Revision != "20" {
		t.Fatalf("wrong continuation: %+v", tail)
	}
	readHistory(t, site, base+"/v1/tickets/1/assignment-history", operator, 0, "")
	readHistory(t, site, history+"?afterRevision=9223372036854775807", operator, 0, "")
	apiSend(t, site, apiRequest(t, history, reader, ""), 403, "forbidden")
	apiSend(t, site, apiRequest(t, current, auditor, ""), 403, "forbidden")
	exporter := site.Token(t, tickettest.Subject, "exporter", apiScopes+" "+ticketReadScopes)
	for _, path := range []string{"", "/assignment-history"} {
		apiSend(t, site, apiRequest(t, current+path, exporter, ""), 403, "forbidden")
		apiSend(t, site, apiRequest(t, current+path, "", ""), 401, "unauthorized")
		apiSend(t, site, apiRequest(t, base+"/v1/tickets/43"+path, operator, ""), 404, "not_found")
		apiSend(t, site, apiRequest(t, base+"/v1/tickets/042"+path, operator, ""), 400, "invalid_request")
		apiSend(t, site, apiRequest(t, current+path, operator, "", apiKey), 400, "invalid_request")
		req := apiRequest(t, current+path, operator, "{}")
		req.Method = http.MethodGet
		apiSend(t, site, req, 400, "invalid_request")
	}
	apiSend(t, site, apiRequest(t, current+"?afterRevision=1", operator, ""), 400, "invalid_request")
	for _, query := range []string{
		"tenant=other", "afterRevision=", "afterRevision=0", "afterRevision=-1",
		"afterRevision=018", "afterRevision=9223372036854775808", "afterRevision=1&afterRevision=2",
		"afterRevision=18&tenant=other", "afterRevision=%zz", "afterRevision=18&afterRevision=%zz",
	} {
		apiSend(t, site, apiRequest(t, history+"?"+query, operator, ""), 400, "invalid_request")
	}
	onlyCurrent := site.Token(t, tickettest.U7Subject, "current", "tickets.read")
	onlyHistory := site.Token(t, tickettest.U7Subject, "history", "tickets.history.read")
	apiSend(t, site, apiRequest(t, history+"?afterRevision=x", onlyCurrent, ""), 403, "forbidden")
	apiSend(t, site, apiRequest(t, current, onlyHistory, ""), 403, "forbidden")

	mutateAssignment(t, site, `UPDATE app.ticket_members SET can_view=true,can_view_history=true
		WHERE tenant_id=$1 AND user_id=$2`, tickettest.OtherTenantID, tickettest.C)
	other, _ := site.Start(t, tickettest.OtherTenantID, true)
	otherReader := site.Token(t, "c", "other", ticketReadScopes)
	otherTicket := other + "/v1/tickets/42"
	checkChange(t, apiSend(t, site, apiRequest(t, otherTicket, otherReader, ""), 200, ""), tickettest.UserID, "10")
	otherPage := readHistory(t, site, otherTicket+"/assignment-history", otherReader, 1, "")
	if otherPage.Changes[0].ActorID != tickettest.C || otherPage.Changes[0].Revision != "10" {
		t.Fatalf("wrong tenant: %+v", otherPage)
	}
	apiSend(t, site, apiRequest(t, otherTicket, operator, ""), 403, "forbidden")
	apiSend(t, site, apiRequest(t, otherTicket+"/assignment-history", operator, ""), 403, "forbidden")
}

func readHistory(t *testing.T, site *apiFixture, url, token string, count int, cursor string) api.AssignmentHistory {
	t.Helper()
	got := apiSend(t, site, apiRequest(t, url, token, ""), 200, "")
	var page api.AssignmentHistory
	tickettest.Check(t, json.Unmarshal(got.Body, &page, json.RejectUnknownMembers(true)))
	if got.Media != "application/json" || page.Changes == nil || len(page.Changes) != count ||
		cursor == "" && bytes.Contains(got.Body, []byte(`"nextAfterRevision"`)) ||
		cursor != "" && (page.NextAfterRevision == nil || *page.NextAfterRevision != cursor) {
		t.Fatalf("expected %d changes, cursor %q: %s", count, cursor, got.Body)
	}
	return page
}

func TestAssignmentHistoryPages(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	tickettest.SeedAssignments(t, site.Admin)
	seedHistoryPages(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, true)
	operator := site.Token(t, tickettest.U7Subject, "operator", "tickets.history.read")
	history := base + "/v1/tickets/9007199254740993/assignment-history"
	first := readHistory(t, site, history, operator, 50, "9007199254741042")
	next := history + "?afterRevision=" + *first.NextAfterRevision
	const membership = `UPDATE app.ticket_members SET can_view_history=$3,active=$4 WHERE tenant_id=$1 AND user_id=$2`
	mutateAssignment(t, site, membership, tickettest.TenantID, tickettest.U7, false, true)
	apiSend(t, site, apiRequest(t, next, operator, ""), 403, "forbidden")
	mutateAssignment(t, site, membership, tickettest.TenantID, tickettest.U7, true, false)
	apiSend(t, site, apiRequest(t, next, operator, ""), 403, "forbidden")
	mutateAssignment(t, site, membership, tickettest.TenantID, tickettest.U7, true, true)
	last := readHistory(t, site, next, operator, 1, "")
	for i, change := range append(first.Changes, last.Changes...) {
		if change.Revision != strconv.FormatInt(9007199254740993+int64(i), 10) {
			t.Fatalf("wrong revision at %d: %s", i, change.Revision)
		}
	}
	readHistory(t, site, history+"?afterRevision=9007199254740993", operator, 50, "")
	for _, column := range []string{"can_view", "can_view_history"} {
		mutateAssignment(t, site, "REVOKE SELECT ("+column+") ON app.ticket_members FROM tickets_app")
		if got := probe.SendWith(site.Client, apiRequest(t, base+"/readyz", "", ""), 4096); got.Status != 503 {
			t.Fatalf("ready without %s: %d", column, got.Status)
		}
		mutateAssignment(t, site, "GRANT SELECT ("+column+") ON app.ticket_members TO tickets_app")
		if got := probe.SendWith(site.Client, apiRequest(t, base+"/readyz", "", ""), 4096); got.Status != 200 {
			t.Fatalf("not ready after restoring %s: %d", column, got.Status)
		}
	}
}

func seedAssignmentHistory(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	tickettest.SeedAssignments(t, admin)
	_, err := admin.Exec(t.Context(), `
		INSERT INTO app.ticket_assignment_change
			(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id,intermediary_peer,intermediary_client_id)
		VALUES ($1,42,18,$2,$3,$4,'portal','portal-client'),
		       ($1,42,20,$2,$4,$5,NULL,NULL),
		       ($6,42,10,$5,$5,$7,NULL,NULL)`,
		tickettest.TenantID, tickettest.U7, tickettest.A, tickettest.B, tickettest.C,
		tickettest.OtherTenantID, tickettest.UserID)
	tickettest.Check(t, err)
	_, err = admin.Exec(t.Context(), `UPDATE app.tickets SET assignee_id=$2,revision=20
		WHERE tenant_id=$1 AND ticket_id=42`, tickettest.TenantID, tickettest.C)
	tickettest.Check(t, err)
	_, err = admin.Exec(t.Context(), `UPDATE app.tickets SET title='Edited after reassignment',revision=revision+1
		WHERE tenant_id=$1 AND ticket_id=42`, tickettest.TenantID)
	tickettest.Check(t, err)
	_, err = admin.Exec(t.Context(), `UPDATE app.tickets SET assignee_id=$2,revision=10
		WHERE tenant_id=$1 AND ticket_id=42`, tickettest.OtherTenantID, tickettest.UserID)
	tickettest.Check(t, err)
}

func seedHistoryPages(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	_, err := admin.Exec(t.Context(), `
		INSERT INTO app.tickets (tenant_id,ticket_id,status,title,assignee_id,revision)
		VALUES ($1,9007199254740993,'open','Long history',$2,9007199254741043)`,
		tickettest.TenantID, tickettest.B)
	tickettest.Check(t, err)
	_, err = admin.Exec(t.Context(), `
		INSERT INTO app.ticket_assignment_change
			(tenant_id,ticket_id,revision,actor_id,previous_assignee_id,new_assignee_id)
		SELECT $1,9007199254740993,r,$2,
		       CASE WHEN r%2=1 THEN $3::uuid ELSE $4::uuid END,
		       CASE WHEN r%2=1 THEN $4::uuid ELSE $3::uuid END
		FROM generate_series(9007199254740993,9007199254741043) r`,
		tickettest.TenantID, tickettest.U7, tickettest.A, tickettest.B)
	tickettest.Check(t, err)
}
