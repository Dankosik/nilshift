//go:build integration

package webhook_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	empty = `SELECT NOT EXISTS(SELECT FROM app.webhook_events) AND NOT EXISTS(SELECT FROM app.river_job)`
	one   = `SELECT (SELECT count(*) FROM app.webhook_events)=1 AND (SELECT count(*) FROM app.river_job)=1
    AND EXISTS (SELECT FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
    WHERE j.args=jsonb_build_object('receipt_id',e.id))`
)
const changed = "pi_other"

func (db database) reset(t *testing.T) {
	t.Helper()
	db.exec(t, "TRUNCATE app.webhook_conflicts,app.webhook_events,app.river_job")
}

func (db database) writeBudget(t *testing.T) {
	db.reset(t)
	cfg := db.cluster.Config("hooks_app")
	cfg.MaxConns = 1
	cfg.WriteLockTimeoutMillis, cfg.WriteStatementTimeoutMillis = 4000, 5000
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "hooks", cfg)
	check(t, err)
	defer pool.Close()
	h, err := handler(t, pool, "acct_a")
	check(t, err)
	s := httptest.NewServer(h)
	defer s.Close()

	t.Run("busy_pool", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		held, err := pool.Acquire(ctx)
		check(t, err)
		defer held.Release()
		expect(t, s, request(ctx, s, body), 503, "unavailable")
		if pool.Stat().CanceledAcquireCount() == 0 {
			t.Fatal("request did not wait for a connection")
		}
		db.assert(t, empty)
	})
	expect(t, s, request(t.Context(), s, body), 200, "")
	db.assert(t, one)

	t.Run("locked_event_without_host_deadline", func(t *testing.T) {
		db.exec(t, "BEGIN; SELECT id FROM app.webhook_events FOR UPDATE")
		defer db.cleanupExec(t, "ROLLBACK")
		ctx, cancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
		defer cancel()
		result := deliver(s, request(ctx, s, body), 503)
		pgtest.AwaitSQL(t, db.admin, time.Second, 5*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='hooks_app' AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
		check(t, <-result)
	})
	ready, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	check(t, pool.Ping(ready))
	expect(t, s, request(t.Context(), s, body), 200, "")
	db.assert(t, one)
}

func (db database) failure(t *testing.T) {
	db.reset(t)
	ctx := t.Context()
	s := mounted(t, db.app, "acct_a")
	db.exec(t, `REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM hooks_app`)
	t.Cleanup(func() {
		db.cleanupExec(t, `GRANT USAGE ON SEQUENCE app.river_job_id_seq TO hooks_app;
			GRANT INSERT (reason) ON app.webhook_conflicts TO hooks_app`)
	})
	expect(t, s, request(ctx, s, body), 503, "unavailable")
	db.assert(t, empty)
	db.exec(t, `GRANT USAGE ON SEQUENCE app.river_job_id_seq TO hooks_app`)
	expect(t, s, request(ctx, s, body), 200, "")
	db.assert(t, one)

	conflict := strings.Replace(body, "pi_123", changed, 1)
	db.exec(t, `REVOKE INSERT (reason) ON app.webhook_conflicts FROM hooks_app`)
	if _, err := handler(t, db.app, "acct_a"); err == nil {
		t.Fatal("insufficient conflict rights accepted")
	}
	expect(t, s, request(ctx, s, conflict), 503, "unavailable")
	db.assert(t, `SELECT state='pending' AND NOT EXISTS (SELECT FROM app.webhook_conflicts) FROM app.webhook_events`)
	db.exec(t, `GRANT INSERT (reason) ON app.webhook_conflicts TO hooks_app`)
	expect(t, s, request(ctx, s, conflict), 200, "")
	db.assert(t, `SELECT e.state='blocked' AND e.projection->>'PaymentIntentID'='pi_123'
        AND c.projection->>'PaymentIntentID'='pi_other' AND c.reason='projection_changed'
        FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id`)
	db.exec(t, `UPDATE app.webhook_conflicts SET resolved_at=now(),resolved_by='operator',resolution='resume',evidence='checked';
        UPDATE app.webhook_events SET state='pending',blocked_reason=NULL`)
	expect(t, s, request(ctx, s, " "+conflict), 200, "")
	expect(t, s, request(ctx, s, body), 200, "")
	db.assert(t, `SELECT state='pending' AND (SELECT count(*)=1 AND bool_and(resolved_at IS NOT NULL)
        FROM app.webhook_conflicts) FROM app.webhook_events`)
	db.assert(t, one)
}

func deliver(s *httptest.Server, req *http.Request, status int) <-chan error {
	done := make(chan error, 1)
	go func() {
		res, err := s.Client().Do(req)
		if err == nil {
			reply, readErr := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if status == 500 && (readErr != nil || !strings.Contains(string(reply), `"code":"outcome_unknown"`)) {
				err = fmt.Errorf("missing uncertain commit outcome: %s", reply)
			}
			if res.StatusCode != status {
				err = fmt.Errorf("response %d, want %d", res.StatusCode, status)
			}
		}
		done <- err
	}()
	return done
}

func (db database) holdCommit(t *testing.T) {
	t.Helper()
	db.exec(t, `CREATE FUNCTION app.hold() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_advisory_xact_lock(102);
            IF NEW.provider_event_id='evt_abort' THEN RAISE EXCEPTION 'rollback'; END IF;
            RETURN NEW;
        END $$;
        CREATE CONSTRAINT TRIGGER hold AFTER INSERT ON app.webhook_events
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold();
        SELECT pg_advisory_lock(102)`)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, err := db.admin.Exec(ctx, `SELECT pg_advisory_unlock_all(); DROP TRIGGER hold ON app.webhook_events; DROP FUNCTION app.hold()`)
		check(t, err)
	})
}

func (db database) waitCommit(t *testing.T) {
	t.Helper()
	pgtest.AwaitSQL(t, db.admin, 3*time.Second, 5*time.Millisecond, `SELECT EXISTS (
        SELECT FROM pg_stat_activity WHERE usename='hooks_app' AND lower(query)='commit' AND wait_event='advisory')`)
}

func (db database) concurrent(t *testing.T) {
	db.reset(t)
	ctx := t.Context()
	gate := db.cluster.Gate(t, "hooks_app")
	startup, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	pool, err := postgres.NewPool(startup, "hooks", gate.Config)
	check(t, err)
	t.Cleanup(pool.Close)
	s := mounted(t, pool, "acct_a")
	firstConn, err := pool.Acquire(startup)
	check(t, err)
	secondConn, err := pool.Acquire(startup)
	firstConn.Release()
	check(t, err)
	secondConn.Release()

	db.holdCommit(t)
	firstCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	first := request(firstCtx, s, body)
	first.Header.Set("Stripe-Signature", signature(body, time.Now().Add(-time.Minute)))
	winner := deliver(s, first, 200)
	db.waitCommit(t)
	loser := deliver(s, request(ctx, s, body), 200)
	pgtest.AwaitSQL(t, db.admin, 3*time.Second, 5*time.Millisecond, `SELECT EXISTS (
        SELECT FROM pg_stat_activity WHERE usename='hooks_app' AND wait_event='transactionid')`)
	db.assert(t, empty)
	gate.Hold()
	db.exec(t, `SELECT pg_advisory_unlock(102)`)
	gate.Wait(t)
	db.assert(t, one)
	cancel()
	if err := <-winner; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected lost HTTP reply, got %v", err)
	}
	gate.Release()
	check(t, <-loser)
	expect(t, s, request(ctx, s, body), 200, "")
	db.assert(t, one)

	other := mounted(t, db.app, "acct_b")
	expect(t, other, request(ctx, other, body), 200, "")
	db.assert(t, `SELECT count(DISTINCT source_id)=2 AND count(DISTINCT river_job_id)=2 FROM app.webhook_events`)
}

func (db database) unknown(t *testing.T) {
	for _, id := range []string{"evt_visible", "evt_abort"} {
		t.Run(id, func(t *testing.T) {
			db.reset(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			gate := db.cluster.Gate(t, "hooks_app")
			pool, err := postgres.NewPool(ctx, "hooks", gate.Config)
			check(t, err)
			t.Cleanup(pool.Close)
			s := mounted(t, pool, "acct_a")
			db.holdCommit(t)
			payload := strings.Replace(body, "evt_probe", id, 1)
			sent := deliver(s, request(ctx, s, payload), 500)
			db.waitCommit(t)
			gate.Hold()
			db.exec(t, `SELECT pg_advisory_unlock(102)`)
			gate.Wait(t)
			gate.Drop()
			check(t, <-sent)
			if id == "evt_visible" {
				db.assert(t, one)
			} else {
				db.assert(t, empty)
			}
			db.exec(t, "ALTER TABLE app.webhook_events DISABLE TRIGGER hold")
			retry := mounted(t, db.app, "acct_a")
			expect(t, retry, request(ctx, retry, payload), 200, "")
			db.assert(t, one)
		})
	}
}
