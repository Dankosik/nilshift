//go:build integration

package integration_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/tickettest"
	"example.com/backend/tests/integration/tickets/internal/api"
	"example.com/backend/tests/integration/tickets/internal/export"
	"example.com/backend/tests/integration/tickets/internal/svc"
)

type startInput struct {
	actor   svc.Actor
	key     string
	request api.StartTicketExportRequest
}

type startResult struct {
	receipt api.AcceptedTicketExport
	outcome idempotency.Outcome
	err     error
}

func (in startInput) run(ctx context.Context, service svc.Service) startResult {
	receipt, outcome, err := service.StartExport(ctx, in.actor, in.key, in.request)
	return startResult{receipt, outcome, err}
}

func (r startResult) accepted(t *testing.T, want idempotency.Outcome) string {
	t.Helper()
	if r.err != nil || r.outcome != want || r.receipt.ExportID == "" {
		t.Fatalf("start = %+v %q %v, want acceptance with outcome %q", r.receipt, r.outcome, r.err, want)
	}
	return r.receipt.ExportID
}

func (r startResult) refused(t *testing.T, want error) {
	t.Helper()
	if !errors.Is(r.err, want) || r.receipt != (api.AcceptedTicketExport{}) || r.outcome != "" {
		t.Fatalf("start = %+v %q %v, want only %v", r.receipt, r.outcome, r.err, want)
	}
}

func checkStarts(t *testing.T, admin *pgx.Conn, want int) {
	t.Helper()
	var receipts, exports, jobs, linked int
	tickettest.Check(t, admin.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM app.request_receipt),
		(SELECT count(*) FROM app.export_runs),
		(SELECT count(*) FROM app.river_job), count(*)
		FROM app.request_receipt r
		JOIN app.export_runs e ON e.export_id::text=r.response->>'export_id'
			AND e.tenant_id=r.tenant_id AND e.user_id=r.principal_id
		JOIN app.river_job j ON j.id=e.river_job_id
		WHERE r.operation='tickets.export.start' AND r.response_version=1 AND r.http_status=202
			AND r.comparison_version=1 AND e.intent_version=2 AND e.input->'filter'->>'format'='csv'
			AND r.intent=e.input->'filter'
			AND e.input->'request'=jsonb_build_object('key',r.idempotency_key,'operation',r.operation)
			AND j.kind=$1 AND j.queue=$2 AND j.args=jsonb_build_object('export_id',e.export_id)
			AND j.state='available'`, exportjob.GenerateArgs{}.Kind(), export.Queue).Scan(&receipts, &exports, &jobs, &linked))
	if receipts != want || exports != want || jobs != want || linked != want {
		t.Fatalf("receipts=%d exports=%d jobs=%d linked=%d, want %d each", receipts, exports, jobs, linked, want)
	}
}

func startService(t *testing.T, cfg postgres.Config, intake svc.Intake) svc.Service {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "tickets", cfg)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	tickettest.Check(t, pool.Ping(ctx))
	var s svc.Service
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var err error
		s, err = svc.Attach(life, pool, intake)
		return err
	})
	t.Cleanup(func() {
		cleanCtx, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer stop()
		tickettest.Check(t, resources.Close(cleanCtx))
	})
	tickettest.Check(t, err)
	tickettest.Check(t, resources.CheckAccess(ctx))
	return s
}

func testStartExport(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	admin := tickettest.Connect(t, cluster.AdminDSN("tickets"))
	all := svc.Intake{Open: true, Closed: true}
	open := startService(t, cluster.Config("tickets_app"), all)
	closed := startService(t, cluster.Config("tickets_app"), svc.Intake{})
	caller := func(t *testing.T) svc.Actor {
		t.Helper()
		id, err := export.Resolve(t.Context(), open.Pool, tickettest.Issuer, tickettest.Subject)
		tickettest.Check(t, err)
		return svc.Actor{TenantID: tickettest.TenantID, UserID: id}
	}
	first := startInput{
		actor: caller(t), key: uuid.NewV7().String(),
		request: api.StartTicketExportRequest{Format: api.Csv, Filters: api.TicketFilters{Status: api.Closed}},
	}
	reset := func(t *testing.T) {
		t.Helper()
		_, err := admin.Exec(t.Context(), `TRUNCATE app.request_receipt, app.export_runs, app.river_job`)
		tickettest.Check(t, err)
	}

	t.Run("producer_access", func(t *testing.T) {
		ctx := t.Context()
		reader := oteltest.RecordMetrics(t)
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := svc.Attach(life, open.Pool, all)
			return err
		})
		tickettest.Check(t, err)
		tickettest.Check(t, resources.CheckAccess(ctx))

		_, err = admin.Exec(ctx, "REVOKE INSERT(intent_version) ON app.export_runs FROM tickets_app")
		tickettest.Check(t, err)
		if err := resources.CheckAccess(ctx); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("producer access = %v, want %v", err, postgres.ErrTarget)
		}
		_, err = admin.Exec(ctx, "GRANT INSERT(intent_version) ON app.export_runs TO tickets_app")
		tickettest.Check(t, err)

		got := make(map[string]int64)
		for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "db_operations_total") {
			phase, _ := point.Attributes.Value("db.phase")
			if phase.AsString() == "export_producer_access" {
				outcome, _ := point.Attributes.Value("db.outcome")
				got[outcome.AsString()] += point.Value
			}
		}
		if len(got) != 2 || got["ok"] != 1 || got["unavailable"] != 1 {
			t.Fatalf("producer access metrics = %v, want one success and one refusal", got)
		}
		_, err = admin.Exec(ctx, "REVOKE INSERT ON app.request_receipt FROM tickets_app")
		tickettest.Check(t, err)
		denied := resources.CheckAccess(ctx)
		_, err = admin.Exec(ctx, "GRANT INSERT ON app.request_receipt TO tickets_app")
		tickettest.Check(t, err)
		if !errors.Is(denied, postgres.ErrTarget) {
			t.Fatalf("missing receipt write grant: %v", denied)
		}
		tickettest.Check(t, resources.CheckAccess(ctx))
		_, err = admin.Exec(ctx, "REVOKE SELECT ON app.request_receipt FROM tickets_app")
		tickettest.Check(t, err)
		denied = resources.CheckAccess(ctx)
		_, err = admin.Exec(ctx, "GRANT SELECT ON app.request_receipt TO tickets_app")
		tickettest.Check(t, err)
		if !errors.Is(denied, postgres.ErrTarget) {
			t.Fatalf("missing receipt read grant: %v", denied)
		}
		tickettest.Check(t, resources.CheckAccess(ctx))
	})

	t.Run("admission", func(t *testing.T) {
		ctx := t.Context()
		id := first.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		retry := first
		retry.actor = caller(t)
		if retry.run(ctx, closed).accepted(t, idempotency.OutcomeReplayed) != id {
			t.Fatal("session change or closed admission replaced the export")
		}
		retry.key = uuid.NewV7().String()
		reader := oteltest.RecordMetrics(t)
		retry.run(ctx, closed).refused(t, svc.ErrAdmissionClosed)
		metrics := oteltest.CollectMetrics(t, reader)
		points := oteltest.IntSumPoints(t, metrics, "idempotency_outcomes_total")
		if len(points) != 1 || points[0].Value != 1 {
			t.Fatalf("export refusal counted %v", points)
		}
		if outcome, _ := points[0].Attributes.Value("op_outcome"); outcome.AsString() != "denied" {
			t.Fatalf("export refusal outcome = %v", outcome)
		}
		var paused int64
		for _, point := range oteltest.IntSumPoints(t, metrics, "db_operations_total") {
			outcome, _ := point.Attributes.Value("db.outcome")
			cause, _ := point.Attributes.Value("db.cause")
			if outcome.AsString() == "denied" && cause.AsString() == "admission_closed" {
				paused += point.Value
			}
		}
		if paused != 1 {
			t.Fatalf("export admission recorded %d database denials", paused)
		}
		checkStarts(t, admin, 1)
		if retry.run(ctx, open).accepted(t, idempotency.OutcomeCreated) == id {
			t.Fatal("a fresh key reused an export")
		}
		checkStarts(t, admin, 2)
	})

	t.Run("pause_open_exports", func(t *testing.T) {
		reset(t)
		ctx := t.Context()
		pending := first
		pending.request.Filters.Status = api.Open
		id := pending.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		onlyClosed := startService(t, cluster.Config("tickets_app"), svc.Intake{Closed: true})
		if pending.run(ctx, onlyClosed).accepted(t, idempotency.OutcomeReplayed) != id {
			t.Fatal("pausing open tickets lost an accepted export")
		}
		first.run(ctx, onlyClosed).refused(t, idempotency.ErrMismatch)
		fresh := first
		fresh.key = uuid.NewV7().String()
		pending.key = fresh.key
		pending.run(ctx, onlyClosed).refused(t, svc.ErrAdmissionClosed)
		fresh.run(ctx, onlyClosed).accepted(t, idempotency.OutcomeCreated)
		checkStarts(t, admin, 2)
	})

	t.Run("scope_and_revocation", func(t *testing.T) {
		reset(t)
		ctx := t.Context()
		id := first.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		other := first
		other.actor.TenantID = tickettest.OtherTenantID
		tenantID := other.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		other.actor = svc.Actor{TenantID: tickettest.TenantID, UserID: tickettest.OtherUserID}
		userID := other.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		if id == tenantID || id == userID || userID == tenantID {
			t.Fatal("tenant or user scopes shared the same export")
		}
		changed := first
		changed.request.Filters.Status = api.Open
		changed.run(ctx, closed).refused(t, idempotency.ErrMismatch)
		_, err := admin.Exec(ctx, `UPDATE app.ticket_members SET can_export=false WHERE tenant_id=$1 AND user_id=$2`, first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		first.run(ctx, open).refused(t, svc.ErrForbidden)
		changed.run(ctx, closed).refused(t, svc.ErrForbidden)
		changed.key = uuid.NewV7().String()
		changed.run(ctx, open).refused(t, svc.ErrForbidden)
		changed.run(ctx, closed).refused(t, svc.ErrForbidden)
		checkStarts(t, admin, 3)
		_, err = admin.Exec(ctx, `UPDATE app.ticket_members SET can_export=true,active=false WHERE tenant_id=$1 AND user_id=$2`, first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		first.run(ctx, open).refused(t, svc.ErrForbidden)
		_, err = admin.Exec(ctx, `UPDATE app.ticket_members SET active=true WHERE tenant_id=$1 AND user_id=$2`, first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		if first.run(ctx, open).accepted(t, idempotency.OutcomeReplayed) != id {
			t.Fatal("restored membership lost access to the original receipt")
		}
		locker := tickettest.Connect(t, cluster.AdminDSN("tickets"))
		lockMember, err := locker.Begin(ctx)
		tickettest.Check(t, err)
		defer func() { _ = postgres.Rollback(ctx, lockMember) }()
		_, err = lockMember.Exec(ctx, `SELECT FROM app.ticket_members WHERE tenant_id=$1 AND user_id=$2 FOR UPDATE`,
			first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		if first.run(ctx, closed).accepted(t, idempotency.OutcomeReplayed) != id {
			t.Fatal("replay blocked on membership lock")
		}
		blockingCfg := cluster.Config("tickets_app")
		blockingCfg.WriteLockTimeoutMillis = 1500
		blocking := startService(t, blockingCfg, all)
		fresh := first
		fresh.key = uuid.NewV7().String()
		blocked := make(chan startResult, 1)
		var lockWG sync.WaitGroup
		defer lockWG.Wait()
		lockWG.Go(func() { blocked <- fresh.run(ctx, blocking) })
		pgtest.AwaitSQL(t, admin, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (
			SELECT FROM pg_stat_activity WHERE usename='tickets_app' AND $1=ANY(pg_blocking_pids(pid)))`, locker.PgConn().PID())
		_, err = lockMember.Exec(ctx, `UPDATE app.ticket_members SET can_export=false WHERE tenant_id=$1 AND user_id=$2`,
			first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		tickettest.Check(t, lockMember.Commit(ctx))
		(<-blocked).refused(t, svc.ErrForbidden)
		_, err = admin.Exec(ctx, `UPDATE app.ticket_members SET can_export=true WHERE tenant_id=$1 AND user_id=$2`,
			first.actor.TenantID, first.actor.UserID)
		tickettest.Check(t, err)
		checkStarts(t, admin, 3)
		for _, foreign := range []string{tenantID, userID} {
			_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET response=jsonb_build_object('export_id',$3::text)
				WHERE tenant_id=$1 AND principal_id=$2`, first.actor.TenantID, first.actor.UserID, foreign)
			tickettest.Check(t, err)
			first.run(ctx, open).refused(t, idempotency.ErrUnresolved)
		}
	})

	t.Run("unknown_intent", func(t *testing.T) {
		reset(t)
		ctx := t.Context()
		id := first.run(ctx, open).accepted(t, idempotency.OutcomeCreated)
		changed := first
		changed.request.Filters.Status = api.Open
		scope := idempotency.Scope{
			TenantID: first.actor.TenantID, PrincipalID: first.actor.UserID, Key: first.key, Operation: "tickets.export.start",
		}
		_, err := admin.Exec(ctx, "UPDATE app.request_receipt SET comparison_version=2")
		tickettest.Check(t, err)
		changed.run(ctx, closed).refused(t, idempotency.ErrUnresolved)
		_, err = admin.Exec(ctx, "UPDATE app.ticket_members SET can_export=false WHERE tenant_id=$1 AND user_id=$2",
			scope.TenantID, scope.PrincipalID)
		tickettest.Check(t, err)
		t.Run("revoked_match", func(t *testing.T) {
			first.run(ctx, open).refused(t, svc.ErrForbidden)
		})
		t.Run("revoked_changed", func(t *testing.T) {
			changed.run(ctx, closed).refused(t, svc.ErrForbidden)
		})
		t.Run("revoked_lost_election", func(t *testing.T) {
			saved, err := idempotency.Lookup(ctx, admin, scope)
			tickettest.Check(t, err)
			_, err = admin.Exec(ctx, "DELETE FROM app.request_receipt")
			tickettest.Check(t, err)
			tx, err := admin.Begin(ctx)
			tickettest.Check(t, err)
			var wg sync.WaitGroup
			defer wg.Wait()
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			winner, err := idempotency.SaveTx(ctx, tx, scope, saved)
			tickettest.Check(t, err)
			if !winner.Inserted {
				t.Fatal("expected an uncommitted winner")
			}
			waiter := make(chan startResult, 1)
			wg.Go(func() { waiter <- changed.run(ctx, closed) })
			pgtest.AwaitSQL(t, admin, 5*time.Second, 5*time.Millisecond, `SELECT EXISTS (
				SELECT FROM pg_locks WHERE locktype='transactionid' AND NOT granted
				AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
			tickettest.Check(t, tx.Commit(ctx))
			(<-waiter).refused(t, svc.ErrForbidden)
		})
		_, err = admin.Exec(ctx, "UPDATE app.ticket_members SET can_export=true WHERE tenant_id=$1 AND user_id=$2",
			scope.TenantID, scope.PrincipalID)
		tickettest.Check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.request_receipt SET comparison_version=1")
		tickettest.Check(t, err)
		if first.run(ctx, closed).accepted(t, idempotency.OutcomeReplayed) != id {
			t.Fatal("restoring access and receipt version lost the original export")
		}
		checkStarts(t, admin, 1)
	})

	for _, tc := range []struct {
		name                           string
		closed, abort, timeout, cancel bool
	}{
		{name: "concurrent_replay"},
		{name: "closed_after_commit", closed: true},
		{name: "closed_after_rollback", closed: true, abort: true},
		{name: "lock_timeout", timeout: true},
		{name: "canceled_waiter", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset(t)
			ctx := t.Context()
			cfg := cluster.Config("tickets_app")
			if tc.timeout {
				cfg.WriteLockTimeoutMillis = 150
			}
			retry := startService(t, cfg, svc.Intake{Open: !tc.closed, Closed: !tc.closed})
			var wg sync.WaitGroup
			defer wg.Wait()
			lock, winner := holdStart(t, admin, &wg, first, open, tc.abort)
			waiter := make(chan startResult, 1)
			waitCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			wg.Go(func() { waiter <- first.run(waitCtx, retry) })
			pgtest.AwaitSQL(t, admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS(
				SELECT FROM pg_locks waiter JOIN pg_locks winner ON winner.pid=ANY(pg_blocking_pids(waiter.pid))
				WHERE waiter.locktype='transactionid' AND NOT waiter.granted
				AND winner.locktype='advisory' AND NOT winner.granted)`)
			if tc.timeout {
				(<-waiter).refused(t, svc.ErrDependencyUnavailable)
			} else if tc.cancel {
				cancel()
				(<-waiter).refused(t, context.Canceled)
			}
			tickettest.Check(t, lock.Rollback(ctx))
			if tc.abort {
				(<-winner).refused(t, postgres.ErrCommitAborted)
				(<-waiter).refused(t, svc.ErrAdmissionClosed)
				checkStarts(t, tickettest.Connect(t, cluster.AdminDSN("tickets")), 0)
				return
			}
			id := (<-winner).accepted(t, idempotency.OutcomeCreated)
			if tc.timeout || tc.cancel {
				if first.run(ctx, open).accepted(t, idempotency.OutcomeReplayed) != id {
					t.Fatal("retry after interrupted wait replaced the export")
				}
			} else if (<-waiter).accepted(t, idempotency.OutcomeReplayedRace) != id {
				t.Fatal("concurrent retry returned a different export")
			}
			checkStarts(t, admin, 1)
		})
	}

	t.Run("lost_commit_reply", func(t *testing.T) {
		reset(t)
		ctx := t.Context()
		gate := cluster.Gate(t, "tickets_app")
		gate.Config.MaxConns = 1
		gated := startService(t, gate.Config, all)
		var wg sync.WaitGroup
		defer wg.Wait()
		defer gate.Drop()
		lock, winner := holdStart(t, admin, &wg, first, gated, false)
		gate.Hold()
		tickettest.Check(t, lock.Rollback(ctx))
		gate.Wait(t)
		var committedID string
		tickettest.Check(t, admin.QueryRow(ctx, `SELECT export_id FROM app.export_runs`).Scan(&committedID))
		gate.Drop()
		(<-winner).refused(t, postgres.ErrCommitUnknown)
		if first.run(ctx, open).accepted(t, idempotency.OutcomeReplayed) != committedID {
			t.Fatal("recovery after lost commit reply replaced the committed export")
		}
		checkStarts(t, admin, 1)
	})
}

func holdStart(t *testing.T, admin *pgx.Conn, wg *sync.WaitGroup, input startInput, service svc.Service, abort bool) (pgx.Tx, <-chan startResult) {
	t.Helper()
	ctx := t.Context()
	decision := "commit"
	if abort {
		decision = "abort"
	}
	_, err := admin.Exec(ctx, `CREATE OR REPLACE FUNCTION app.pause_export() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(301);
			IF TG_ARGV[0]='abort' THEN RAISE serialization_failure; END IF;
			RETURN NEW;
		END;
		$$;
		DROP TRIGGER IF EXISTS pause_export ON app.export_runs;
		CREATE CONSTRAINT TRIGGER pause_export AFTER INSERT ON app.export_runs
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.pause_export('`+decision+`')`)
	tickettest.Check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, _ = admin.Exec(cleanCtx, "DROP TRIGGER IF EXISTS pause_export ON app.export_runs; DROP FUNCTION IF EXISTS app.pause_export()")
	})
	lock, err := admin.Begin(ctx)
	tickettest.Check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, lock)
	})
	_, err = lock.Exec(ctx, `SELECT pg_advisory_xact_lock(301)`)
	tickettest.Check(t, err)
	result := make(chan startResult, 1)
	wg.Go(func() { result <- input.run(ctx, service) })
	pgtest.AwaitSQL(t, admin, 2*time.Second, 5*time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted
		AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`)
	return lock, result
}
