//go:build integration

package integration_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
)

func TestReassignmentAcrossReplicas(t *testing.T) {
	db := tickettest.Start(t)
	site := newAPI(t, db)
	tickettest.SeedAssignments(t, site.Admin)
	t.Run("lost_delegated_reply", func(t *testing.T) {
		lostDelegatedReply(t, site)
	})

	mutateAssignment(t, site, `CREATE FUNCTION app.pause_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(302);
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER pause_assignment AFTER INSERT ON app.ticket_assignment_change
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.pause_assignment()`)
	for _, race := range []struct {
		name, body, key, waitingQuery string
	}{
		{"lost_commit_reply", assignB, apiKey, "INSERT INTO app.request_receipt%"},
		{"competing_intents", strings.Replace(assignB, tickettest.B, tickettest.C, 1), keyC, "%FROM app.tickets%"},
	} {
		t.Run(race.name, func(t *testing.T) {
			mutateAssignment(t, site, "TRUNCATE app.request_receipt, app.ticket_assignment_change")
			mutateAssignment(t, site, "UPDATE app.tickets SET assignee_id=$1,revision=17 WHERE tenant_id=$2 AND ticket_id=42", tickettest.A, tickettest.TenantID)
			checkAssignments(t, site, tickettest.A, 17, 0)
			var gate *postgrestest.Gate
			first := *site
			if race.key == apiKey {
				gate = db.Gate(t, "tickets_app")
				gate.Config.MaxConns = 1
				first.Config.Postgres = gate.Config
			}
			a, processA := first.Start(t, tickettest.TenantID, true)
			b, processB := site.Start(t, tickettest.TenantID, true)
			token := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign")
			ctx := t.Context()
			var wg sync.WaitGroup
			defer wg.Wait()
			send := func(base, body, key string) <-chan probe.HTTPResult {
				req := apiRequest(t, base+reassignPath, token, body, key)
				result := make(chan probe.HTTPResult, 1)
				wg.Go(func() { result <- probe.SendWith(site.Client, req, 4096) })
				return result
			}
			if gate != nil {
				defer gate.Drop()
			}
			blocker := tickettest.Connect(t, db.AdminDSN("tickets"))
			lock, err := blocker.Begin(ctx)
			tickettest.Check(t, err)
			defer func() { _ = postgres.Rollback(ctx, lock) }()
			_, err = lock.Exec(ctx, "SELECT pg_advisory_xact_lock(302)")
			tickettest.Check(t, err)
			pid := blocker.PgConn().PID()
			winner := send(a, assignB, apiKey)
			pgtest.AwaitSQL(t, site.Admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
				SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted
				AND $1=ANY(pg_blocking_pids(pid)))`, pid)
			waiter := send(b, race.body, race.key)
			pgtest.AwaitSQL(t, site.Admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
				SELECT FROM pg_stat_activity waiter
				JOIN pg_locks winner ON winner.pid=ANY(pg_blocking_pids(waiter.pid))
				WHERE waiter.usename='tickets_app' AND waiter.wait_event='transactionid'
				AND waiter.query LIKE $2 AND winner.locktype='advisory' AND NOT winner.granted
				AND $1=ANY(pg_blocking_pids(winner.pid)))`, pid, race.waitingQuery)
			if gate != nil {
				gate.Hold()
			}
			tickettest.Check(t, lock.Rollback(ctx))
			if gate != nil {
				gate.Wait(t)
				checkAssignments(t, site, tickettest.B, 18, 1)
				gate.Drop()
				apiCheck(t, <-winner, 500, "outcome_unknown")
				got := <-waiter
				apiCheck(t, got, 200, "")
				checkChange(t, got, tickettest.B, "18")
				checkReassignmentLogs(t, processA, token, "unknown")
				checkReassignmentLogs(t, processB, token, "replayed_race")
			} else {
				got := <-winner
				apiCheck(t, got, 200, "")
				checkChange(t, got, tickettest.B, "18")
				apiCheck(t, <-waiter, 409, "version_conflict")
				checkReassignmentLogs(t, processA, token, "created")
				checkReassignmentLogs(t, processB, token, "aborted")
			}
			checkAssignments(t, site, tickettest.B, 18, 1)
			checkAssignmentReceipts(t, site, 1)
		})
	}
}

func lostDelegatedReply(t *testing.T, site *apiFixture) {
	a, processA := site.Start(t, tickettest.TenantID, true)
	b, processB := site.Start(t, tickettest.TenantID, true)
	rpc := newTicketRPC(t, site)
	const mixedKey = `"019A0000-0000-7000-8000-000000000001"`
	key, err := httpcommand.ParseKey(mixedKey)
	tickettest.Check(t, err)
	rpc.dropReply(t, rpcRequest(key, tickettest.B, 17), rpc.exchange(t, tickettest.U7Subject), func() {
		checkAssignmentReceipts(t, site, 1)
		var committed bool
		tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT revision=18 AND assignee_id=$2
			FROM app.tickets WHERE tenant_id=$1 AND ticket_id=42`, tickettest.TenantID, tickettest.B).Scan(&committed))
		if !committed {
			t.Fatal("ticket change missing while RPC reply was withheld")
		}
	})
	token := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign "+ticketReadScopes)
	replay := func(base string) {
		t.Helper()
		checkChange(t, apiSend(t, site, apiRequest(t, base+reassignPath, token, assignB, mixedKey), 200, ""), tickettest.B, "18")
	}
	replay(b)
	checkChange(t, apiSend(t, site, apiRequest(t, a+reassignPath, token, assignC, keyC), 200, ""), tickettest.C, "19")
	checkHistory := func(base string) {
		t.Helper()
		replay(base)
		current := base + "/v1/tickets/42"
		checkChange(t, apiSend(t, site, apiRequest(t, current, token, ""), 200, ""), tickettest.C, "19")
		page := readHistory(t, site, current+"/assignment-history", token, 2, "")
		first, second := page.Changes[0], page.Changes[1]
		if first.Revision != "18" || first.ActorID != tickettest.U7 || first.PreviousAssigneeID != tickettest.A ||
			first.NewAssigneeID != tickettest.B || first.Intermediary == nil ||
			first.Intermediary.Peer != portalPeer || first.Intermediary.ClientID != portalID ||
			second.Revision != "19" || second.ActorID != tickettest.U7 || second.PreviousAssigneeID != tickettest.B ||
			second.NewAssigneeID != tickettest.C || second.Intermediary != nil {
			t.Fatal("assignment history lost the original transitions or their authors")
		}
		checkAssignmentReceipts(t, site, 2)
	}
	checkHistory(b)
	checkReassignmentLogs(t, processA, token, "created")
	checkReassignmentLogs(t, processB, token, "replayed")
	restarted, _ := site.Start(t, tickettest.TenantID, true)
	checkHistory(restarted)
}

func checkAssignmentReceipts(t *testing.T, site *apiFixture, count int) {
	t.Helper()
	var receipts, facts, linked int
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM app.request_receipt), (SELECT count(*) FROM app.ticket_assignment_change), count(*)
		FROM app.request_receipt r JOIN app.ticket_assignment_change h
		  ON r.tenant_id=h.tenant_id AND r.principal_id=h.actor_id
		  AND r.response=jsonb_build_object('ticketId',h.ticket_id::text,'revision',h.revision::text,'assigneeId',h.new_assignee_id)
		WHERE r.operation='tickets.reassign' AND r.tenant_id=$1 AND r.principal_id=$2 AND h.ticket_id=42
		  AND (r.idempotency_key=$3 AND h.revision=18 AND h.new_assignee_id=$4
		    OR r.idempotency_key=$5 AND h.revision=19 AND h.new_assignee_id=$6)`,
		tickettest.TenantID, tickettest.U7, strings.Trim(apiKey, `"`), tickettest.B, strings.Trim(keyC, `"`), tickettest.C).
		Scan(&receipts, &facts, &linked))
	if receipts != count || facts != count || linked != count {
		t.Fatalf("got %d receipts, %d facts, %d linked, want %d each", receipts, facts, linked, count)
	}
}

func checkReassignmentLogs(t *testing.T, process *probe.Process, token, outcome string) {
	t.Helper()
	tickettest.Check(t, process.Stop())
	logs := process.Output()
	for _, secret := range []string{
		token, strings.Trim(apiKey, `"`), strings.Trim(keyC, `"`), tickettest.TenantID,
		tickettest.U7, `"u7"`, tickettest.A, tickettest.B, tickettest.C, "/v1/tickets/42",
	} {
		if strings.Contains(strings.ToLower(logs), secret) || strings.Contains(logs, secret) {
			t.Fatal("Tickets diagnostics exposed a token, key, identity or ticket")
		}
	}
	if !strings.Contains(logs, `"op_outcome":"`+outcome+`"`) || !strings.Contains(logs, `"op_ref":"`) {
		t.Fatalf("missing operation reference or %s outcome", outcome)
	}
}
