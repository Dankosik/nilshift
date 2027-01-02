//go:build integration

package handler_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/messaging/orders/integration/buyer"
	"example.com/backend/tests/messaging/orders/internal/expiry"
	"example.com/backend/tests/messaging/orders/internal/expiryworker"
	"example.com/backend/tests/messaging/orders/internal/handler"
	"example.com/backend/tests/messaging/orders/internal/jobregistry"
	"example.com/backend/tests/messaging/orders/internal/repository"
	"example.com/backend/tests/messaging/orders/internal/svc"
)

func captureLogs(t testing.TB) *probe.SyncBuffer {
	t.Helper()
	buf := &probe.SyncBuffer{}
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func cleanupContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func cancelDraft(ctx context.Context, serve http.HandlerFunc, draftID string, expectedRevision int64, idemKey string) *httptest.ResponseRecorder {
	payload := fmt.Sprintf(`{"expectedRevision":%d}`, expectedRevision)
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/drafts/"+draftID+"/cancel", strings.NewReader(payload))
	r.Header.Set("Authorization", "Bearer fixture-buyer")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", idemKey)
	w := httptest.NewRecorder()
	serve(w, r)
	return w
}

func mountWithConfig(t *testing.T, cfg postgres.Config, target string, authorize func(*http.Request) handler.Buyer) (*svc.ServiceContext, http.HandlerFunc) {
	t.Helper()
	config := service.LocalConfig{ListenOn: "127.0.0.1:8080", Profile: "local", MaxConcurrent: 32, MaxBytes: 4096, TimeoutMillis: 1800}
	orderSvc, err := svc.New(t.Context(), config, service.Peer{Target: target, TimeoutMillis: 400}, cfg)
	check(t, err)
	t.Cleanup(func() { check(t, orderSvc.Close()) })
	check(t, orderSvc.Drafts.Store.Pool.Ping(t.Context()))
	mux := http.NewServeMux()
	handler.Register(mux, orderSvc.Drafts, config.MaxBytes, authorize)
	server, err := web.New(web.LocalServer(config), mux, web.WithReady(orderSvc.Ready))
	check(t, err)
	return orderSvc, server.ServeHTTP
}

func awaitSQL(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	pgtest.AwaitSQL(t, db, 10*time.Second, 5*time.Millisecond, sql, args...)
}

func assertSQLTrue(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("condition failed: %s", sql)
	}
}

func installTransitionCounter(t *testing.T, db *pgx.Conn) {
	t.Helper()
	_, err := db.Exec(t.Context(), `CREATE SEQUENCE app.draft_transitions;
		GRANT USAGE ON SEQUENCE app.draft_transitions TO orders_app, orders_worker;
		CREATE FUNCTION app.count_transition() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status IS DISTINCT FROM OLD.status OR NEW.revision IS DISTINCT FROM OLD.revision THEN
				PERFORM nextval('app.draft_transitions');
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE TRIGGER count_transition AFTER UPDATE ON app.order_draft
			FOR EACH ROW EXECUTE FUNCTION app.count_transition()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_, _ = db.Exec(cleanCtx, `DROP TRIGGER IF EXISTS count_transition ON app.order_draft;
			DROP FUNCTION IF EXISTS app.count_transition();
			DROP SEQUENCE IF EXISTS app.draft_transitions`)
	})
}

func transitionCount(t *testing.T, db *pgx.Conn) int64 {
	t.Helper()
	var n int64
	var called bool
	check(t, db.QueryRow(t.Context(), `SELECT last_value, is_called FROM app.draft_transitions`).Scan(&n, &called))
	if !called {
		return 0
	}
	return n
}

func startExpiryWorker(t *testing.T, cluster *pgtest.Cluster) func() {
	return startExpiryWorkerWith(t, cluster, nil)
}

func startExpiryWorkerWith(t *testing.T, cluster *pgtest.Cluster, wrap func(*expiryworker.Worker) river.Worker[expiry.DraftExpiryCheck]) func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	pool, err := postgres.NewWorkerPool(ctx, "orders", cluster.Config("orders_worker"))
	cancel()
	check(t, err)
	base := &expiryworker.Worker{Pool: pool}
	var worker river.Worker[expiry.DraftExpiryCheck] = base
	if wrap != nil {
		worker = wrap(base)
	}
	r := jobregistry.Local(worker)
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(runCtx, pool, r) }()
	wait := sync.OnceValue(func() error {
		stop()
		err := <-done
		pool.Close()
		return err
	})
	t.Cleanup(func() {
		if err := wait(); err != nil {
			t.Errorf("expiry worker exit: %v", err)
		}
	})
	return func() {
		t.Helper()
		check(t, wait())
	}
}

func installCommitBarrier(t *testing.T, db *pgx.Conn, lockID int64, status string) func() {
	t.Helper()
	ctx := t.Context()
	_, err := db.Exec(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(%d);
		CREATE FUNCTION app.hold_transition_%d() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM set_config('lock_timeout','5s',true);
			PERFORM set_config('statement_timeout','5s',true);
			PERFORM pg_advisory_xact_lock(%d);
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER hold_transition_%d AFTER UPDATE ON app.order_draft
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='%s')
			EXECUTE FUNCTION app.hold_transition_%d()`, lockID, lockID, lockID, lockID, status, lockID))
	check(t, err)
	release := sync.OnceFunc(func() {
		cleanCtx, cleanCancel := cleanupContext(t)
		defer cleanCancel()
		var unlocked bool
		if err := db.QueryRow(cleanCtx, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, lockID)).Scan(&unlocked); err != nil || !unlocked {
			t.Errorf("unlock barrier %d: unlocked=%v err=%v", lockID, unlocked, err)
		}
		if _, err := db.Exec(cleanCtx, fmt.Sprintf(`DROP TRIGGER IF EXISTS hold_transition_%d ON app.order_draft;
			DROP FUNCTION IF EXISTS app.hold_transition_%d()`, lockID, lockID)); err != nil {
			t.Errorf("drop barrier %d: %v", lockID, err)
		}
	})
	t.Cleanup(release)
	return release
}

type cancelEnv struct {
	cluster  *pgtest.Cluster
	observer *pgx.Conn
	target   string
}

func (e *cancelEnv) connectAdmin(t *testing.T) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), e.cluster.AdminDSN("orders"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func (e *cancelEnv) reset(t *testing.T) {
	t.Helper()
	_, err := e.observer.Exec(t.Context(), `TRUNCATE app.order_draft, app.draft_request, app.request_receipt, app.river_job, app.river_leader CASCADE;
		SELECT setval('app.draft_transitions', 1, false)`)
	check(t, err)
}

func (*cancelEnv) createDraft(t *testing.T, serve http.HandlerFunc) repository.Response {
	t.Helper()
	w := post(t.Context(), serve, body, `"`+uuid.New().String()+`"`)
	if w.Code != http.StatusCreated {
		t.Fatalf("create draft returned %d %s", w.Code, w.Body.String())
	}
	var created repository.Response
	check(t, json.Unmarshal(w.Body.Bytes(), &created))
	return created
}

func (e *cancelEnv) awaitCommitPID(t *testing.T, usename string) int32 {
	t.Helper()
	awaitSQL(t, e.observer, `SELECT EXISTS (
		SELECT FROM pg_stat_activity
		WHERE usename=$1 AND lower(query)='commit'
		  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
	)`, usename)
	var pid int32
	check(t, e.observer.QueryRow(t.Context(), `SELECT pid FROM pg_stat_activity
		WHERE usename=$1 AND lower(query)='commit'
		  AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`, usename).Scan(&pid))
	return pid
}

func testDraftCancelTransition(t *testing.T, cluster *pgtest.Cluster, observer *pgx.Conn, _ *controlledCatalog, target string) {
	env := &cancelEnv{cluster: cluster, observer: observer, target: target}
	installTransitionCounter(t, env.observer)

	t.Run("user_wins_lost_commit_and_parallel_retry", env.userWinsLostCommitAndParallelRetry)
	t.Run("worker_wins_against_cancel", env.workerWinsAgainstCancel)
	t.Run("deadline_boundary_after_lock_wait_and_blocker_rollback", env.deadlineBoundaryAfterLockWaitAndBlockerRollback)
	t.Run("commit_deadline_unknown_and_precommit_timeouts", env.commitDeadlineUnknownAndPrecommitTimeouts)
	t.Run("observability_logs_spans_and_metrics", env.observabilityLogsSpansAndMetrics)
}

func (e *cancelEnv) userWinsLostCommitAndParallelRetry(t *testing.T) {
	e.reset(t)
	gate := e.cluster.Gate(t, "orders_app")
	_, replicaA := mountWithConfig(t, gate.Config, e.target, buyer.Access(""))
	_, replicaB := mountWithConfig(t, e.cluster.Config("orders_app"), e.target, buyer.Access(""))

	draft := e.createDraft(t, replicaB)
	_, err := e.observer.Exec(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now() WHERE kind='order_draft_expiry_v1'`)
	check(t, err)
	claimed, resume := make(chan struct{}), make(chan struct{})
	releaseResume := sync.OnceFunc(func() { close(resume) })
	stopWorker := startExpiryWorkerWith(t, e.cluster, func(base *expiryworker.Worker) river.Worker[expiry.DraftExpiryCheck] {
		return river.WorkFunc(func(ctx context.Context, job *river.Job[expiry.DraftExpiryCheck]) error {
			if job.Attempt == 1 {
				close(claimed)
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return base.Work(ctx, job)
		})
	})
	t.Cleanup(releaseResume)
	select {
	case <-claimed:
	case <-time.After(10 * time.Second):
		t.Fatal("expiry job was not claimed before race")
	}
	release := installCommitBarrier(t, e.observer, 931, "cancelled")
	_, err = e.observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()+interval '500 milliseconds' WHERE draft_id=$1`, draft.DraftID)
	check(t, err)

	cancelKey := `"` + uuid.New().String() + `"`
	reqCtx, cancelReqs := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReqs()
		releaseResume()
		release()
		gate.Drop()
		wg.Wait()
	}()

	resA := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { resA <- cancelDraft(reqCtx, replicaA, draft.DraftID, 1, cancelKey) })

	winnerPID := e.awaitCommitPID(t, "orders_app")

	awaitSQL(t, e.observer, `SELECT expires_at<=now() FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	releaseResume()

	resB := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { resB <- cancelDraft(reqCtx, replicaB, draft.DraftID, 1, cancelKey) })

	awaitSQL(t, e.observer, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='orders_worker' AND $1=ANY(pg_blocking_pids(pid))
	) AND EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='orders_app' AND pid<>$1 AND $1=ANY(pg_blocking_pids(pid))
	)`, winnerPID)

	gate.Hold()
	release()
	gate.Wait(t)

	assertSQLTrue(t, e.observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	assertSQLTrue(t, e.observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
	if got := transitionCount(t, e.observer); got != 1 {
		t.Fatalf("expected 1 transition before drop, got %d", got)
	}

	gate.Drop()
	gotA := <-resA
	problem(t, gotA, http.StatusInternalServerError, "outcome_unknown")
	if strings.Contains(gotA.Body.String(), draft.DraftID) || strings.Contains(gotA.Body.String(), "cancelled") {
		t.Fatalf("outcome_unknown disclosed provisional state: %s", gotA.Body.String())
	}

	gotB := <-resB
	if gotB.Code != http.StatusOK {
		t.Fatalf("parallel retry on replica B got %d %s", gotB.Code, gotB.Body.String())
	}
	var canceled repository.CancelResponse
	check(t, json.Unmarshal(gotB.Body.Bytes(), &canceled))
	if canceled != (repository.CancelResponse{DraftID: draft.DraftID, Status: "cancelled", Revision: 2}) {
		t.Fatalf("unexpected cancel response %+v", canceled)
	}

	awaitSQL(t, e.observer, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
	stopWorker()
	assertSQLTrue(t, e.observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	assertSQLTrue(t, e.observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
	if got := transitionCount(t, e.observer); got != 1 {
		t.Fatalf("expected exactly 1 transition after worker settled, got %d", got)
	}

	replay := cancelDraft(t.Context(), replicaB, draft.DraftID, 1, cancelKey)
	if replay.Code != http.StatusOK || !bytes.Equal(replay.Body.Bytes(), gotB.Body.Bytes()) {
		t.Fatalf("subsequent replay got %d %s", replay.Code, replay.Body.String())
	}
	problem(t, cancelDraft(t.Context(), replicaB, draft.DraftID, 1, `"`+uuid.New().String()+`"`), http.StatusConflict, "version_conflict")
	problem(t, cancelDraft(t.Context(), replicaB, draft.DraftID, 2, `"`+uuid.New().String()+`"`), http.StatusConflict, "version_conflict")
	assertSQLTrue(t, e.observer, `SELECT count(*)=1 FROM app.request_receipt WHERE operation='cancel_draft'`)
	if got := transitionCount(t, e.observer); got != 1 {
		t.Fatalf("expected transitions to stay 1, got %d", got)
	}
}

func (e *cancelEnv) workerWinsAgainstCancel(t *testing.T) {
	e.reset(t)
	_, replica := mountWithConfig(t, e.cluster.Config("orders_app"), e.target, buyer.Access(""))
	draft := e.createDraft(t, replica)
	_, err := e.observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()-interval '1 second' WHERE draft_id=$1`, draft.DraftID)
	check(t, err)
	_, err = e.observer.Exec(t.Context(), `UPDATE app.river_job SET scheduled_at=now()-interval '1 second' WHERE kind='order_draft_expiry_v1'`)
	check(t, err)

	release := installCommitBarrier(t, e.observer, 932, "expired")
	stopWorker := startExpiryWorker(t, e.cluster)

	workerPID := e.awaitCommitPID(t, "orders_worker")

	cancelKey := `"` + uuid.New().String() + `"`
	reqCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		release()
		wg.Wait()
	}()

	res := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { res <- cancelDraft(reqCtx, replica, draft.DraftID, 1, cancelKey) })

	awaitSQL(t, e.observer, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
	)`, workerPID)

	release()
	problem(t, <-res, http.StatusConflict, "conflict")
	awaitSQL(t, e.observer, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE kind='order_draft_expiry_v1'`)
	stopWorker()

	problem(t, cancelDraft(t.Context(), replica, draft.DraftID, 1, cancelKey), http.StatusConflict, "conflict")
	assertSQLTrue(t, e.observer, `SELECT status='expired' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	assertSQLTrue(t, e.observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
	if got := transitionCount(t, e.observer); got != 1 {
		t.Fatalf("expected 1 transition when worker won, got %d", got)
	}
}

func (e *cancelEnv) deadlineBoundaryAfterLockWaitAndBlockerRollback(t *testing.T) {
	e.reset(t)
	cfg := e.cluster.Config("orders_app")
	cfg.WriteLockTimeoutMillis = 900
	cfg.WriteStatementTimeoutMillis = 1200
	_, replica := mountWithConfig(t, cfg, e.target, buyer.Access(""))
	draft := e.createDraft(t, replica)

	blocker := e.connectAdmin(t)
	_, err := e.observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=clock_timestamp()+interval '400 milliseconds' WHERE draft_id=$1`, draft.DraftID)
	check(t, err)
	tx, err := blocker.Begin(t.Context())
	check(t, err)
	reqCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		_ = postgres.Rollback(t.Context(), tx)
		wg.Wait()
	}()
	var locked string
	check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draft.DraftID).Scan(&locked))
	var blockerPID int32
	check(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&blockerPID))

	res := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { res <- cancelDraft(reqCtx, replica, draft.DraftID, 1, `"`+uuid.New().String()+`"`) })

	awaitSQL(t, e.observer, `SELECT EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
	)`, blockerPID)
	assertSQLTrue(t, e.observer, `SELECT a.xact_start < d.expires_at
		FROM pg_stat_activity a, app.order_draft d
		WHERE a.usename='orders_app' AND $1=ANY(pg_blocking_pids(a.pid)) AND d.draft_id=$2`, blockerPID, draft.DraftID)
	awaitSQL(t, e.observer, `SELECT clock_timestamp()>=expires_at FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	check(t, tx.Rollback(t.Context()))

	problem(t, <-res, http.StatusConflict, "conflict")
	assertSQLTrue(t, e.observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draft.DraftID)
	assertSQLTrue(t, e.observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
	if got := transitionCount(t, e.observer); got != 0 {
		t.Fatalf("expected 0 transitions after deadline elapsed during lock wait, got %d", got)
	}
}

func (e *cancelEnv) commitDeadlineUnknownAndPrecommitTimeouts(t *testing.T) {
	e.reset(t)
	gate := e.cluster.Gate(t, "orders_app")
	_, replicaA := mountWithConfig(t, gate.Config, e.target, buyer.Access(""))
	_, replicaB := mountWithConfig(t, e.cluster.Config("orders_app"), e.target, buyer.Access(""))

	draftLock := e.createDraft(t, replicaB)
	blocker := e.connectAdmin(t)
	tx, err := blocker.Begin(t.Context())
	check(t, err)
	defer func() { _ = postgres.Rollback(t.Context(), tx) }()
	var locked string
	check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draftLock.DraftID).Scan(&locked))

	timeoutKey := `"` + uuid.New().String() + `"`
	tightCtx, tightCancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
	problem(t, cancelDraft(tightCtx, replicaB, draftLock.DraftID, 1, timeoutKey), http.StatusGatewayTimeout, "timeout")
	tightCancel()

	shortAcquireCtx, shortAcquireCancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	problem(t, cancelDraft(shortAcquireCtx, replicaB, draftLock.DraftID, 1, timeoutKey), http.StatusGatewayTimeout, "timeout")
	shortAcquireCancel()

	assertSQLTrue(t, e.observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftLock.DraftID)
	assertSQLTrue(t, e.observer, `SELECT NOT EXISTS(SELECT FROM app.request_receipt WHERE operation='cancel_draft')`)
	if got := transitionCount(t, e.observer); got != 0 {
		t.Fatalf("expected 0 transitions after pre-commit timeouts, got %d", got)
	}
	check(t, tx.Rollback(t.Context()))
	afterTimeout := cancelDraft(t.Context(), replicaB, draftLock.DraftID, 1, timeoutKey)
	if afterTimeout.Code != http.StatusOK {
		t.Fatalf("retry after pre-commit timeout got %d %s", afterTimeout.Code, afterTimeout.Body.String())
	}

	draftCommit := e.createDraft(t, replicaB)
	release := installCommitBarrier(t, e.observer, 933, "cancelled")
	commitKey := `"` + uuid.New().String() + `"`
	reqCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		release()
		gate.Drop()
		wg.Wait()
	}()
	res := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { res <- cancelDraft(reqCtx, replicaA, draftCommit.DraftID, 1, commitKey) })

	e.awaitCommitPID(t, "orders_app")
	gate.Hold()
	release()
	gate.Wait(t)

	gotCommitTimeout := <-res
	problem(t, gotCommitTimeout, http.StatusInternalServerError, "outcome_unknown")
	gate.Drop()
	assertSQLTrue(t, e.observer, `SELECT status='cancelled' AND revision=2 FROM app.order_draft WHERE draft_id=$1`, draftCommit.DraftID)
	recovered := cancelDraft(t.Context(), replicaB, draftCommit.DraftID, 1, commitKey)
	if recovered.Code != http.StatusOK {
		t.Fatalf("replay after commit deadline returned %d %s", recovered.Code, recovered.Body.String())
	}
}

func (e *cancelEnv) observabilityLogsSpansAndMetrics(t *testing.T) {
	e.reset(t)
	recorder := oteltest.RecordSpans(t)
	reader := oteltest.RecordMetrics(t)

	var allow atomic.Bool
	allow.Store(true)
	orderSvc, replica := mountWithConfig(t, e.cluster.Config("orders_app"), e.target, func(r *http.Request) handler.Buyer {
		b := buyer.Access("")(r)
		b.CanOrder = func(id uuid.UUID) bool { return allow.Load() && id.String() == product }
		return b
	})

	draftOK := e.createDraft(t, replica)
	draftExpired := e.createDraft(t, replica)
	draftContended := e.createDraft(t, replica)
	_, err := e.observer.Exec(t.Context(), `UPDATE app.order_draft SET expires_at=now()-interval '1 minute' WHERE draft_id=$1`, draftExpired.DraftID)
	check(t, err)

	logs := captureLogs(t)
	recorder.Reset()

	type expectation struct {
		ref     string
		outcome string
	}
	var expected []expectation
	var rawKeys []string
	record := func(raw, wantOutcome string) string {
		rawKeys = append(rawKeys, raw)
		ref := idempotency.Scope{
			TenantID:    "10000000-0000-4000-8000-000000000001",
			PrincipalID: "20000000-0000-4000-8000-000000000001",
			Operation:   repository.CancelOperation,
			Key:         raw,
		}.Ref()
		expected = append(expected, expectation{ref: ref, outcome: wantOutcome})
		return `"` + raw + `"`
	}

	problem(t, cancelDraft(t.Context(), replica, uuid.New().String(), 1, record(uuid.New().String(), "failed")), http.StatusNotFound, "not_found")
	problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 2, record(uuid.New().String(), "failed")), http.StatusConflict, "version_conflict")
	problem(t, cancelDraft(t.Context(), replica, draftExpired.DraftID, 1, record(uuid.New().String(), "failed")), http.StatusConflict, "conflict")

	winRaw := uuid.New().String()
	if w := cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "created")); w.Code != http.StatusOK {
		t.Fatalf("cancel returned %d %s", w.Code, w.Body.String())
	}
	if w := cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "replayed")); w.Code != http.StatusOK {
		t.Fatalf("replay returned %d %s", w.Code, w.Body.String())
	}
	problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 2, record(winRaw, "mismatch")), http.StatusUnprocessableEntity, "idempotency_payload_mismatch")
	allow.Store(false)
	problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "denied")), http.StatusForbidden, "forbidden")
	allow.Store(true)

	_, err = e.observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=201 WHERE idempotency_key=$1`, winRaw)
	check(t, err)
	problem(t, cancelDraft(t.Context(), replica, draftOK.DraftID, 1, record(winRaw, "unknown")), http.StatusInternalServerError, "outcome_unknown")
	_, err = e.observer.Exec(t.Context(), `UPDATE app.request_receipt SET http_status=200 WHERE idempotency_key=$1`, winRaw)
	check(t, err)

	blocker := e.connectAdmin(t)
	tx, err := blocker.Begin(t.Context())
	check(t, err)
	cancelCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		_ = postgres.Rollback(t.Context(), tx)
		wg.Wait()
	}()
	var locked string
	check(t, tx.QueryRow(t.Context(), `SELECT draft_id::text FROM app.order_draft WHERE draft_id=$1 FOR UPDATE`, draftContended.DraftID).Scan(&locked))
	var blockerPID int32
	check(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&blockerPID))

	problem(t, cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(uuid.New().String(), "unavailable")), http.StatusServiceUnavailable, "dependency_unavailable")

	tightCtx, tightCancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
	problem(t, cancelDraft(tightCtx, replica, draftContended.DraftID, 1, record(uuid.New().String(), "timeout")), http.StatusGatewayTimeout, "timeout")
	tightCancel()

	const waiting = `EXISTS (
		SELECT FROM pg_stat_activity WHERE usename='orders_app' AND $1=ANY(pg_blocking_pids(pid))
	)`
	awaitSQL(t, e.observer, "SELECT NOT "+waiting, blockerPID)
	check(t, orderSvc.Drafts.Store.Pool.Ping(t.Context()))
	cancelDone := make(chan *httptest.ResponseRecorder, 1)
	canceledKey := record(uuid.New().String(), "canceled")
	wg.Go(func() { cancelDone <- cancelDraft(cancelCtx, replica, draftContended.DraftID, 1, canceledKey) })
	awaitSQL(t, e.observer, "SELECT "+waiting, blockerPID)
	cancelReq()
	problem(t, <-cancelDone, 499, "request_canceled")
	check(t, tx.Rollback(t.Context()))

	check(t, orderSvc.Drafts.Store.Pool.Ping(t.Context()))
	_, err = e.observer.Exec(t.Context(), `CREATE FUNCTION app.abort_cancel_commit() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		RAISE EXCEPTION 'synthetic commit abort' USING ERRCODE = '40001';
	END;
	$$;
	CREATE CONSTRAINT TRIGGER abort_cancel_commit AFTER UPDATE ON app.order_draft
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status='cancelled')
		EXECUTE FUNCTION app.abort_cancel_commit()`)
	check(t, err)
	dropAbortTrigger := sync.OnceFunc(func() {
		cleanCtx, cleanCancel := cleanupContext(t)
		defer cleanCancel()
		if _, err := e.observer.Exec(cleanCtx, `DROP TRIGGER IF EXISTS abort_cancel_commit ON app.order_draft;
			DROP FUNCTION IF EXISTS app.abort_cancel_commit()`); err != nil {
			t.Errorf("drop abort_cancel_commit: %v", err)
		}
	})
	t.Cleanup(dropAbortTrigger)
	abortRaw := uuid.New().String()
	problem(t, cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(abortRaw, "aborted")), http.StatusServiceUnavailable, "dependency_unavailable")
	dropAbortTrigger()
	assertSQLTrue(t, e.observer, `SELECT status='draft' AND revision=1 FROM app.order_draft WHERE draft_id=$1`, draftContended.DraftID)
	if w := cancelDraft(t.Context(), replica, draftContended.DraftID, 1, record(abortRaw, "created")); w.Code != http.StatusOK {
		t.Fatalf("retry after commit abort got %d %s", w.Code, w.Body.String())
	}

	rawLog := logs.String()
	for _, k := range rawKeys {
		if strings.Contains(rawLog, k) {
			t.Fatalf("raw idempotency key %s leaked into logs", k)
		}
	}
	var gotLogs []expectation
	var accessLogs int
	for line := range strings.Lines(rawLog) {
		var event struct {
			Msg       string `json:"msg"`
			Route     string `json:"route"`
			OpRef     string `json:"op_ref"`
			OpOutcome string `json:"op_outcome"`
		}
		if json.Unmarshal([]byte(line), &event) != nil {
			continue
		}
		if event.Msg == "cancel draft" {
			gotLogs = append(gotLogs, expectation{ref: event.OpRef, outcome: event.OpOutcome})
		}
		if event.Msg == "http request" && event.Route == "/v1/drafts/{draftId}/cancel" {
			accessLogs++
		}
	}
	if !slices.Equal(gotLogs, expected) {
		t.Fatalf("log operation outcomes = %+v, want %+v", gotLogs, expected)
	}
	if accessLogs != len(expected) {
		t.Fatalf("cancel access logs = %d, want %d", accessLogs, len(expected))
	}

	var gotSpans int
	for _, span := range recorder.Ended() {
		attrs := make(map[string]string, len(span.Attributes()))
		for _, kv := range span.Attributes() {
			attrs[string(kv.Key)] = kv.Value.AsString()
		}
		if attrs["http.route"] != "/v1/drafts/{draftId}/cancel" {
			continue
		}
		for _, k := range rawKeys {
			if strings.Contains(fmt.Sprint(span.Attributes()), k) {
				t.Fatalf("raw idempotency key %s leaked into span", k)
			}
		}
		gotSpans++
	}
	if gotSpans != len(expected) {
		t.Fatalf("cancel spans = %d, want %d", gotSpans, len(expected))
	}

	metrics := oteltest.CollectMetrics(t, reader)
	gotErrors := map[string]uint64{}
	var totalCount uint64
	for _, dp := range oteltest.HistogramPoints(t, metrics, "http.server.request.duration") {
		route, _ := dp.Attributes.Value("http.route")
		if route.AsString() != "/v1/drafts/{draftId}/cancel" {
			continue
		}
		totalCount += dp.Count
		errType, _ := dp.Attributes.Value("error.type")
		if errType.AsString() != "" {
			gotErrors[errType.AsString()] += dp.Count
		}
	}
	wantErrors := map[string]uint64{
		"not_found":                    1,
		"version_conflict":             1,
		"conflict":                     1,
		"idempotency_payload_mismatch": 1,
		"forbidden":                    1,
		"outcome_unknown":              1,
		"dependency_unavailable":       2,
		"request_canceled":             1,
		"timeout":                      1,
	}
	if totalCount != uint64(len(expected)) || !maps.Equal(gotErrors, wantErrors) {
		t.Fatalf("http.server.request.duration count=%d errors=%v, want count=%d errors=%v",
			totalCount, gotErrors, len(expected), wantErrors)
	}
}
