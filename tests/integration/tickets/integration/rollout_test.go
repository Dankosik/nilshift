//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/export"
)

func testTicketExportRollout(t *testing.T, db *pgtest.Cluster) {
	t.Helper()
	const (
		readyKey   = `"019a0000-0000-7000-8000-000000000001"`
		pendingKey = `"019a0000-0000-7000-8000-000000000002"`
		racingKey  = `"019a0000-0000-7000-8000-000000000003"`
		newKey     = `"019a0000-0000-7000-8000-000000000004"`
	)
	site := newAPI(t, db)
	admin := site.Admin
	worker := tickettest.StartWorker(t, db.Config("tickets_worker"))
	old, process := site.Start(t, tickettest.TenantID, true)
	token := site.Token(t, tickettest.Subject, "rollout", apiScopes)
	post := func(base, key string) string {
		t.Helper()
		req := apiRequest(t, base+apiExports, token, apiClosed, key)
		return apiReceipt(t, apiSend(t, site, req, http.StatusAccepted, ""))
	}
	ready := post(old, readyKey)
	jobID := func() int64 {
		t.Helper()
		var id int64
		tickettest.Check(t, admin.QueryRow(t.Context(), `SELECT j.id
			FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
			WHERE e.export_id=$1 AND j.args=jsonb_build_object('export_id',e.export_id)`, ready).Scan(&id))
		return id
	}
	originalJob := jobID()
	waitPublished(t, admin, worker, ready)
	if err := worker.Stop(); err != nil {
		t.Fatal(err)
	}
	pending := post(old, pendingKey)
	if out, err := db.Migration(t, "..", "tickets").CombinedOutput(); err != nil || !bytes.Contains(out, []byte("applied=0")) {
		t.Fatalf("migrating with retained exports: %v, %s", err, out)
	}
	closed, _ := site.Start(t, tickettest.TenantID, false)
	inflight := drainWithReplay(t, site, process, old, closed, token, racingKey)
	if post(closed, racingKey) != inflight || post(closed, readyKey) != ready {
		t.Fatal("lost the original acceptance during drain")
	}
	apiSend(t, site, apiRequest(t, closed+apiExports, token, apiClosed, newKey), http.StatusServiceUnavailable, "unavailable")
	checkObligations(t, admin, 3)
	get := func(path string) probe.HTTPResult {
		t.Helper()
		return apiSend(t, site, apiRequest(t, closed+path, token, ""), http.StatusOK, "")
	}
	var state struct {
		Status string `json:"status"`
		Result struct {
			Path string `json:"download_path"`
		} `json:"result"`
	}
	if err := json.Unmarshal(get("/v1/ticket-exports/"+pending).Body, &state); err != nil || state.Status != "pending" {
		t.Fatalf("pending export lost: %v %v", state, err)
	}
	download := func(id string) {
		t.Helper()
		path := "/v1/ticket-exports/" + id
		if err := json.Unmarshal(get(path).Body, &state); err != nil || state.Status != "succeeded" || state.Result.Path != path+"/file" {
			t.Fatalf("missing result during pause: %v %v", state, err)
		}
		if string(get(state.Result.Path).Body) != tickettest.ClosedCSV {
			t.Fatal("wrong CSV during pause")
		}
	}
	download(ready)
	tickettest.Expire(t, admin, ready)
	worker = tickettest.StartWorker(t, db.Config("tickets_worker"))
	for _, id := range []string{pending, inflight} {
		waitPublished(t, admin, worker, id)
		download(id)
	}
	pgtest.AwaitSQLWhileRunning(t, admin, worker, 30*time.Second, 50*time.Millisecond,
		"SELECT result_bytes IS NULL AND status = 'succeeded' FROM app.export_runs WHERE export_id = $1", ready)
	if post(closed, readyKey) != ready || jobID() != originalJob {
		t.Fatal("replay after cleanup changed export or job")
	}
	apiSend(t, site, apiRequest(t, closed+"/v1/ticket-exports/"+ready+"/file", token, ""), http.StatusGone, "gone")
	checkObligations(t, admin, 3)
	reopened, _ := site.Start(t, tickettest.TenantID, true)
	id := post(reopened, newKey)
	if post(reopened, newKey) != id {
		t.Fatal("resume created two exports")
	}
	waitPublished(t, admin, worker, id)
	checkObligations(t, admin, 4)
}

func waitPublished(t *testing.T, conn *pgx.Conn, worker *probe.Process, id string) {
	t.Helper()
	pgtest.AwaitSQLWhileRunning(t, conn, worker, 15*time.Second, 20*time.Millisecond, `
		SELECT e.status='succeeded' AND j.state='completed'
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
		WHERE e.export_id=$1`, id)
}

func checkObligations(t *testing.T, conn *pgx.Conn, n int) {
	t.Helper()
	var ok bool
	err := conn.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM app.request_receipt)=$1
			AND (SELECT count(*) FROM app.export_runs)=$1
			AND (SELECT count(*) FROM app.river_job WHERE kind=$2)=$1
			AND count(*)=$1
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id
			JOIN app.request_receipt r ON r.response->>'export_id'=e.export_id::text
		WHERE j.kind=$2 AND j.args=jsonb_build_object('export_id',e.export_id)`, n, exportjob.GenerateArgs{}.Kind()).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("want exactly %d linked obligations: %v", n, err)
	}
}

func drainWithReplay(t *testing.T, site *apiFixture, process *probe.Process, old, closed, token, key string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	var group sync.WaitGroup
	defer func() {
		cancel()
		group.Wait()
	}()
	post := func(base string) <-chan probe.HTTPResult {
		t.Helper()
		req := apiRequest(t, base+apiExports, token, apiClosed, key).WithContext(ctx)
		result := make(chan probe.HTTPResult, 1)
		group.Go(func() {
			result <- probe.SendWith(site.Client, req, export.MaxCSVBytes)
		})
		return result
	}
	tx, err := site.Admin.Begin(ctx)
	tickettest.Check(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.export_runs IN SHARE MODE")
	tickettest.Check(t, err)
	first := post(old)
	pgtest.AwaitSQL(t, site.Admin, 5*time.Second, 5*time.Millisecond, `
		SELECT EXISTS(SELECT FROM pg_locks WHERE relation='app.export_runs'::regclass
			AND mode='RowExclusiveLock' AND NOT granted)`)
	replay := post(closed)
	pgtest.AwaitSQL(t, site.Admin, 5*time.Second, 5*time.Millisecond, `
		SELECT EXISTS(SELECT FROM pg_locks winner JOIN pg_locks waiter ON winner.pid=ANY(pg_blocking_pids(waiter.pid))
			WHERE winner.relation='app.export_runs'::regclass AND NOT winner.granted
				AND waiter.locktype='transactionid' AND NOT waiter.granted)`)
	tickettest.Check(t, process.Signal(syscall.SIGTERM))
	pendingReady := errors.New("API still ready during drain")
	_, err = backoff.Retry(ctx, func() (struct{}, error) {
		r := probe.SendWith(site.Client, apiRequest(t, old+"/readyz", "", "").WithContext(ctx), 4096)
		if r.Err != nil {
			return struct{}{}, backoff.Permanent(r.Err)
		}
		if r.Status == http.StatusServiceUnavailable {
			return struct{}{}, nil
		}
		if r.Status != http.StatusOK {
			return struct{}{}, backoff.Permanent(fmt.Errorf("unexpected readiness during drain: %d", r.Status))
		}
		return struct{}{}, pendingReady
	}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	tickettest.Check(t, err)
	tickettest.Check(t, tx.Rollback(ctx))
	winner, second := <-first, <-replay
	apiCheck(t, winner, http.StatusAccepted, "")
	apiCheck(t, second, http.StatusAccepted, "")
	id := apiReceipt(t, winner)
	if apiReceipt(t, second) != id {
		t.Fatal("paused instance lost the in-flight winner")
	}
	tickettest.Check(t, process.WaitContext(ctx))
	return id
}
