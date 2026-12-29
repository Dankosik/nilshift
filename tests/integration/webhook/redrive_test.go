//go:build integration

package webhook_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/ingest/schema"
	"example.com/backend/tests/fixtures/pgtest"
)

const scope = "stripe:test:acct_a:probe"

func retry(id string) ingest.Review {
	return ingest.Review{OperationID: uuid.NewV7().String(), ReceiptID: id, EvidenceID: uuid.NewV7().String(), Action: ingest.Retry}
}

func (db database) redrive(t *testing.T) {
	db.reset(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	migrator, err := pgxpool.New(ctx, db.cluster.DSN("hooks_migrator"))
	check(t, err)
	defer migrator.Close()
	ddl, err := os.ReadFile("../../../internal/platform/webhook/ingest/redrive.sql")
	check(t, err)
	_, err = migrator.Exec(ctx, string(ddl))
	check(t, err)
	check(t, postgres.CheckAccess(ctx, migrator, schema.VerifyRecoverySQL))
	operator := db.cluster.WebhookOperator(t, db.admin, scope)
	check(t, postgres.CheckAccess(ctx, migrator, schema.VerifyRecoverySQL))
	for _, drift := range []struct{ grant, revoke string }{
		{"GRANT MAINTAIN ON app.webhook_events TO hooks_worker", "REVOKE MAINTAIN ON app.webhook_events FROM hooks_worker"},
		{"GRANT REFERENCES(id) ON app.webhook_events TO hooks_app", "REVOKE REFERENCES(id) ON app.webhook_events FROM hooks_app"},
		{"GRANT SELECT ON app.webhook_events TO PUBLIC", "REVOKE SELECT ON app.webhook_events FROM PUBLIC"},
		{"GRANT SELECT(projection) ON app.webhook_events TO hooks_operator", "REVOKE SELECT(projection) ON app.webhook_events FROM hooks_operator"},
	} {
		db.exec(t, drift.grant)
		if err := postgres.CheckAccess(ctx, migrator, schema.VerifyRecoverySQL); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("verification after %s returned %v", drift.grant, err)
		}
		db.exec(t, drift.revoke)
		check(t, postgres.CheckAccess(ctx, migrator, schema.VerifyRecoverySQL))
	}
	check(t, postgres.CheckAccess(ctx, operator, `SELECT NOT has_column_privilege('app.webhook_events','projection','SELECT')
        AND NOT has_column_privilege('app.webhook_conflicts','projection','SELECT')
        AND NOT has_column_privilege('app.webhook_events','reference','UPDATE')`))
	reader := pgtest.DiagnosticReader(t, db.admin, "webhook.sql")
	s := mounted(t, db.app, "acct_a")
	expect(t, s, request(ctx, s, body), 200, "")
	var id string
	check(t, db.admin.QueryRow(ctx, "SELECT id FROM app.webhook_events").Scan(&id))
	t.Run("gap_check", func(t *testing.T) {
		base := ingest.Gap{
			SourceID:        scope,
			Start:           time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC),
			End:             time.Date(2026, 3, 9, 14, 0, 0, 0, time.UTC),
			HistoryVerified: true,
		}
		existing := base
		existing.EventID = "evt_probe"
		if err := existing.Check(ctx, db.worker, scope); !errors.Is(err, ingest.ErrReceived) || !strings.Contains(err.Error(), id) {
			t.Fatalf("existing gap check = %v, want ErrReceived with %s", err, id)
		}
		if err := existing.Check(ctx, operator, scope); !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("operator gap check = %v, want insufficient privilege", err)
		}
		missing := base
		missing.EventID = "evt_missing"
		if err := missing.Check(ctx, db.worker, scope); err != nil {
			t.Fatalf("missing gap check = %v, want nil", err)
		}
	})
	db.exec(t, `UPDATE app.river_job SET state='cancelled', finalized_at=now()`)
	var ok bool
	check(t, reader.QueryRow(ctx, `SELECT count(*)=1 AND max(age)=
   now()-(SELECT created_at FROM diagnostics.webhook_receipts) AND bool_and(reason='cancelled')
   FROM diagnostics.webhook_receipts WHERE state='pending'`).Scan(&ok))
	if !ok {
		t.Fatal("missing cancelled receipt or wrong age")
	}
	command := retry(id)
	for _, pool := range []*pgxpool.Pool{db.app, db.worker, migrator} {
		if _, err := ingest.Redrive(ctx, pool, scope, command); !errors.Is(err, ingest.ErrReview) {
			t.Fatalf("unauthorized: %v", err)
		}
	}
	if _, err := ingest.Redrive(ctx, operator, "stripe:test:acct_b:probe", command); !errors.Is(err, ingest.ErrReview) {
		t.Fatalf("wrong source: %v", err)
	}
	t.Run("incompatible_job", func(t *testing.T) {
		db.exec(t, `UPDATE app.river_job SET state='available', finalized_at=NULL, args=args || '{"version":2}'::jsonb`)
		defer db.exec(t, "UPDATE app.river_job SET state='cancelled', finalized_at=now(), args=args-'version'")
		stop := db.run(t, func(ctx context.Context, job *river.Job[ingest.Args]) error {
			_, err := ingest.LoadForAttempt(ctx, db.worker, job)
			return err
		})
		pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond, "SELECT finalized_at IS NOT NULL FROM app.river_job")
		stop()
		db.assert(t, "SELECT state='cancelled' FROM app.river_job")
		if _, err := ingest.Redrive(ctx, operator, scope, command); !errors.Is(err, ingest.ErrReview) {
			t.Fatalf("retry with incompatible arguments: %v", err)
		}
		db.assert(t, "SELECT NOT EXISTS(TABLE app.webhook_actions)")
	})
	for _, want := range []string{"retried", "replaced"} {
		t.Run(want, func(t *testing.T) {
			if want == "replaced" {
				db.exec(t, "DELETE FROM app.river_job")
				db.assert(t, "SELECT state='pending' FROM app.webhook_events")
				check(t, reader.QueryRow(ctx, `SELECT reason='missing' AND job_state='missing'
                    FROM diagnostics.webhook_receipts WHERE receipt_id=$1`, id).Scan(&ok))
				if !ok {
					t.Fatal("missing job was not detected")
				}
			}
			db.exec(t, `CREATE FUNCTION app.stop_review() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 RAISE EXCEPTION 'abort'; END $$; CREATE TRIGGER stop_review BEFORE INSERT ON app.webhook_actions
 FOR EACH ROW EXECUTE FUNCTION app.stop_review()`)
			command = retry(id)
			if _, err := ingest.Redrive(ctx, operator, scope, command); err == nil {
				t.Fatal("committed without audit")
			}
			db.assert(t, `SELECT NOT EXISTS(SELECT FROM app.river_job WHERE state='available')
 AND NOT EXISTS(SELECT FROM app.webhook_actions WHERE operation_id=$1)`, command.OperationID)
			db.exec(t, "DROP TRIGGER stop_review ON app.webhook_actions; DROP FUNCTION app.stop_review()")
			lock, err := db.worker.Begin(ctx)
			check(t, err)
			defer func() { _ = postgres.Rollback(ctx, lock) }()
			_, err = lock.Exec(ctx, "SELECT id FROM app.webhook_events FOR UPDATE")
			check(t, err)
			results := make(chan error, 2)
			for range 2 {
				go func() {
					result, err := ingest.Redrive(ctx, operator, scope, command)
					if err == nil && (result.Decision != want || result.RiverJobID <= 0) {
						err = errors.New("wrong replay outcome")
					}
					results <- err
				}()
			}
			pgtest.AwaitSQL(t, db.admin, 3*time.Second, 5*time.Millisecond, `SELECT count(*)=2
                FROM pg_stat_activity WHERE usename='hooks_operator' AND wait_event_type='Lock'`)
			check(t, lock.Commit(ctx))
			for range 2 {
				check(t, <-results)
			}
			db.assert(t, `SELECT count(*)=1 AND bool_and(e.state='pending' AND j.state='available' AND a.decision=$2)
 FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
 JOIN app.webhook_actions a ON a.river_job_id=j.id WHERE a.operation_id=$1`, command.OperationID, want)
			if _, err := ingest.Redrive(ctx, operator, scope, retry(id)); !errors.Is(err, ingest.ErrActive) {
				t.Fatalf("active: %v", err)
			}
			db.exec(t, "UPDATE app.river_job SET state='cancelled',finalized_at=now()")
			got, err := ingest.Redrive(ctx, operator, scope, command)
			check(t, err)
			if got.Decision != want {
				t.Fatalf("replayed %v", got)
			}
			db.assert(t, "SELECT river_job_id=$2 FROM app.webhook_actions WHERE operation_id=$1", command.OperationID, got.RiverJobID)
			changed := command
			changed.EvidenceID = uuid.NewV7().String()
			if _, err := ingest.Redrive(ctx, operator, scope, changed); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("changed replay: %v", err)
			}
			db.assert(t, "SELECT count(*)=1 AND bool_and(state='cancelled') FROM app.river_job")
			db.lostReply(t, operator, id, want)
			if want == "replaced" {
				db.assert(t, "SELECT river_job_id<>$2 FROM app.webhook_events WHERE id=$1", id, got.RiverJobID)
				again, err := ingest.Redrive(ctx, operator, scope, command)
				check(t, err)
				if again != got {
					t.Fatal("review followed a later replacement")
				}
			}
		})
	}
	t.Run("archived_decision", func(t *testing.T) {
		review := retry(id)
		_, err := operator.Exec(ctx, `INSERT INTO app.webhook_actions
            (operation_id,receipt_id,evidence_id,action,decision)
            VALUES ($1,$2,$3,'retry','unbound')`, review.OperationID, id, review.EvidenceID)
		check(t, err)
		got, err := ingest.Redrive(ctx, operator, scope, review)
		check(t, err)
		if got != (ingest.ReviewResult{Decision: "unbound"}) {
			t.Fatalf("changed archived decision: %v", got)
		}
		_, err = db.admin.Exec(ctx, "DELETE FROM app.webhook_operators WHERE login='hooks_operator' AND source_id=$1", scope)
		check(t, err)
		got, err = ingest.Redrive(ctx, operator, scope, review)
		if !errors.Is(err, ingest.ErrReview) || got != (ingest.ReviewResult{}) {
			t.Fatalf("replayed after revocation: %v, %v", got, err)
		}
		_, err = db.admin.Exec(ctx, "INSERT INTO app.webhook_operators (login,source_id) VALUES ('hooks_operator',$1)", scope)
		check(t, err)
	})
	t.Run("resolve", func(t *testing.T) {
		first := strings.Replace(body, "pi_123", "pi_first", 1)
		expect(t, s, request(ctx, s, first), 200, "")
		review := retry(id)
		review.Action = ingest.Resume
		check(t, db.admin.QueryRow(ctx, "SELECT id FROM app.webhook_conflicts WHERE resolved_at IS NULL").Scan(&review.ConflictID))
		expect(t, s, request(ctx, s, strings.Replace(body, "pi_123", "pi_resume", 1)), 200, "")
		for range 2 {
			got, err := ingest.Redrive(ctx, operator, scope, review)
			check(t, err)
			if got.Decision != "conflict" {
				t.Fatalf("new conflict missed during review: %v", got)
			}
			db.assert(t, "SELECT river_job_id=$2 FROM app.webhook_events WHERE id=$1", review.ReceiptID, got.RiverJobID)
		}
		db.assert(t, `SELECT e.state='blocked' AND j.state='cancelled' FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`)
		for _, action := range []ingest.Action{ingest.Resume, ingest.Close} {
			change := strings.Replace(body, "pi_123", "pi_"+string(action), 1)
			expect(t, s, request(ctx, s, change), 200, "")
			command := retry(id)
			if _, err := ingest.Redrive(ctx, operator, scope, command); !errors.Is(err, ingest.ErrReview) {
				t.Fatalf("retry resolved conflict: %v", err)
			}
			command.Action = action
			check(t, db.admin.QueryRow(ctx, "SELECT id FROM app.webhook_conflicts WHERE resolved_at IS NULL").Scan(&command.ConflictID))
			for range 2 {
				_, err := ingest.Redrive(ctx, operator, scope, command)
				check(t, err)
			}
			expect(t, s, request(ctx, s, change), 200, "")
			db.assert(t, `SELECT count(*)=1 AND bool_and(c.resolved_by='hooks_operator' AND c.evidence=$2 AND c.resolution=$3)
 FROM app.webhook_conflicts c WHERE c.id=$1`, command.ConflictID, command.EvidenceID, string(action))
			db.assert(t, "SELECT NOT EXISTS (SELECT FROM app.webhook_conflicts WHERE resolved_at IS NULL)")
			if action == ingest.Resume {
				db.assert(t, `SELECT e.state='pending' AND j.state='available' FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`)
				db.exec(t, "UPDATE app.river_job SET state='cancelled',finalized_at=now()")
			}
		}
		db.exec(t, "DELETE FROM app.river_job")
		expect(t, s, request(ctx, s, body), 200, "")
		db.assert(t, `SELECT count(*)=1 AND bool_and(state='completed' AND outcome='operator_closed')
 AND NOT EXISTS(TABLE app.river_job) FROM app.webhook_events`)
		var output string
		check(t, reader.QueryRow(ctx, `SELECT string_agg(to_jsonb(r)::text || to_jsonb(c)::text || to_jsonb(a)::text,'')
 FROM diagnostics.webhook_receipts r JOIN diagnostics.webhook_conflicts c USING(receipt_id)
 JOIN diagnostics.webhook_actions a ON c.conflict_id=a.conflict_id`).Scan(&output))
		for _, canary := range []string{secret, "evt_probe", "acct_a", "pi_123", "private_canary"} {
			if strings.Contains(output, canary) {
				t.Fatal("unfiltered diagnostics")
			}
		}
	})
	db.exec(t, `CREATE TABLE IF NOT EXISTS app.effects (id uuid PRIMARY KEY);
        TRUNCATE app.effects;
        GRANT INSERT ON app.effects TO hooks_worker`)
	for _, mode := range []string{"retried", "replaced"} {
		t.Run("late_"+mode, func(t *testing.T) {
			payload := strings.Replace(body, "evt_probe", "evt_"+mode, 1)
			expect(t, s, request(ctx, s, payload), 200, "")
			check(t, db.admin.QueryRow(ctx, "SELECT id FROM app.webhook_events WHERE state='pending'").Scan(&id))
			db.late(t, operator, id, mode)
			change := strings.Replace(payload, "pi_123", "pi_late", 1)
			expect(t, s, request(ctx, s, change), 200, "")
			resolution := retry(id)
			resolution.Action = ingest.Close
			check(t, reader.QueryRow(ctx, `SELECT conflict_id FROM diagnostics.webhook_conflicts
                   WHERE receipt_id=$1 AND resolved_at IS NULL`, id).Scan(&resolution.ConflictID))
			_, err := ingest.Redrive(ctx, operator, scope, resolution)
			check(t, err)
			expect(t, s, request(ctx, s, change), 200, "")
			db.assert(t, `SELECT outcome='applied' AND NOT EXISTS(SELECT FROM app.webhook_conflicts
                  WHERE receipt_id=$1 AND resolved_at IS NULL) FROM app.webhook_events WHERE id=$1`, id)
		})
	}
	t.Run("resume_completed", func(t *testing.T) {
		for _, tc := range []struct{ limit, remaining int }{{3, 2}, {1, 1}} {
			event := "evt_" + uuid.NewV7().String()
			expect(t, s, request(ctx, s, strings.Replace(body, "evt_probe", event, 1)), 200, "")
			var receipt string
			var prior int64
			check(t, db.admin.QueryRow(ctx, `UPDATE app.river_job j SET max_attempts=$2
                FROM app.webhook_events e WHERE e.provider_event_id=$1 AND j.id=e.river_job_id
                RETURNING e.id,j.id`, event, tc.limit).Scan(&receipt, &prior))
			stop := db.run(t, func(ctx context.Context, job *river.Job[ingest.Args]) error {
				attempt, err := ingest.LoadForAttempt(ctx, db.worker, job)
				if err != nil {
					return err
				}
				return attempt.Run(func(pgx.Tx) (ingest.Decision, error) {
					if job.ID == prior {
						return ingest.Blocked("review", ""), nil
					}
					return ingest.Completed("applied", ""), nil
				})
			})
			pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond,
				"SELECT state='blocked' FROM app.webhook_events WHERE id=$1", receipt)
			review := retry(receipt)
			review.Action = ingest.Resume
			first, err := ingest.Redrive(ctx, operator, scope, review)
			check(t, err)
			if first.Decision != "replaced" || first.RiverJobID <= 0 || first.RiverJobID == prior {
				t.Fatalf("missing replacement job: %v", first)
			}
			again, err := ingest.Redrive(ctx, operator, scope, review)
			check(t, err)
			if again != first {
				t.Fatal("review replay changed the recorded job")
			}
			pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond,
				"SELECT state='completed' FROM app.webhook_events WHERE id=$1", receipt)
			stop()
			db.assert(t, `SELECT j.id<>$2 AND j.state='completed' AND j.max_attempts=$3 AND a.river_job_id=$4
                AND (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$2)
                FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id
                JOIN app.webhook_actions a ON a.river_job_id=j.id WHERE a.operation_id=$1`,
				review.OperationID, prior, tc.remaining, first.RiverJobID)
		}
	})
	t.Run("retention", func(t *testing.T) {
		complete := strings.Replace(body, "evt_probe", "evt_replaced", 1)
		pending := strings.Replace(body, "evt_probe", "evt_pending", 1)
		expect(t, s, request(ctx, s, pending), 200, "")
		expect(t, s, request(ctx, s, strings.Replace(complete, "pi_123", "pi_disputed", 1)), 200, "")
		db.exec(t, "DELETE FROM app.river_job WHERE state='completed'")
		expect(t, s, request(ctx, s, complete), 200, "")
		db.assert(t, `SELECT count(*)=1 AND bool_and(e.outcome='applied' AND c.resolved_at IS NULL)
            AND (SELECT count(*) FROM app.river_job)=1
            AND EXISTS(SELECT FROM app.webhook_events pending JOIN app.river_job j ON pending.river_job_id=j.id
                WHERE pending.provider_event_id='evt_pending' AND pending.state='pending' AND j.state='available')
            FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id
            WHERE e.provider_event_id='evt_replaced' AND c.resolved_at IS NULL`)
	})
}

func (db database) lostReply(t *testing.T, operator *pgxpool.Pool, id, want string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	gate := db.cluster.Gate(t, "hooks_operator")
	gate.Config.LockTimeoutMillis = 5000
	gate.Config.StatementTimeoutMillis = 5000
	pool, err := postgres.NewOperatorPool(ctx, "hooks", gate.Config)
	check(t, err)
	defer pool.Close()
	defer gate.Drop()
	if want == "replaced" {
		db.exec(t, "DELETE FROM app.river_job")
	}
	db.exec(t, `CREATE FUNCTION app.hold_action() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(103); RETURN NEW; END $$;
        CREATE CONSTRAINT TRIGGER hold_action AFTER INSERT ON app.webhook_actions
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_action();
        SELECT pg_advisory_lock(103)`)
	command := retry(id)
	done := make(chan error, 1)
	go func() {
		result, err := ingest.Redrive(ctx, pool, scope, command)
		if result != (ingest.ReviewResult{}) {
			t.Errorf("reported a decision before commit confirmation: %v", result)
		}
		done <- err
	}()
	pgtest.AwaitSQL(t, db.admin, 3*time.Second, 5*time.Millisecond, `SELECT EXISTS (
        SELECT FROM pg_stat_activity WHERE usename='hooks_operator' AND lower(query)='commit' AND wait_event='advisory')`)
	gate.Hold()
	db.exec(t, "SELECT pg_advisory_unlock(103)")
	gate.Wait(t)
	gate.Drop()
	if err := <-done; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("expected unknown commit: %v", err)
	}
	db.assert(t, "SELECT count(*)=1 AND bool_and(state='available') FROM app.river_job")
	db.exec(t, `DROP TRIGGER hold_action ON app.webhook_actions; DROP FUNCTION app.hold_action();
        UPDATE app.river_job SET state='cancelled',finalized_at=now()`)
	got, err := ingest.Redrive(ctx, operator, scope, command)
	check(t, err)
	if got.Decision != want {
		t.Fatalf("replayed %v after lost reply", got)
	}
	db.assert(t, `SELECT count(*)=1 AND bool_and(river_job_id=$2)
        FROM app.webhook_actions WHERE operation_id=$1`, command.OperationID, got.RiverJobID)
	db.assert(t, "SELECT count(*)=1 AND bool_and(state='cancelled') FROM app.river_job")
}

func (db database) run(t *testing.T, work func(context.Context, *river.Job[ingest.Args]) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	registry := jobs.NewRegistry()
	jobs.RegisterWorker(registry, 1, river.WorkFunc(work))
	done := make(chan error, 1)
	go func() { done <- jobs.Run(ctx, db.worker, registry) }()
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			check(t, <-done)
		}
	}
	t.Cleanup(stop)
	return stop
}

func (db database) late(t *testing.T, operator *pgxpool.Pool, id, mode string) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	db.exec(t, `UPDATE app.river_job SET max_attempts=1 WHERE state='available'`)
	stop := db.run(t, func(ctx context.Context, job *river.Job[ingest.Args]) error {
		if _, err := ingest.LoadForAttempt(ctx, db.worker, job); err != nil {
			return err
		}
		return errors.New("provider unavailable")
	})
	pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond, `SELECT EXISTS(SELECT FROM app.river_job WHERE state='discarded' AND attempt=1)`)
	stop()
	_, err := ingest.Redrive(ctx, operator, scope, retry(id))
	check(t, err)
	pause := func(outcome string) (func(), func()) {
		started := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		finish := db.run(t, func(ctx context.Context, job *river.Job[ingest.Args]) error {
			attempt, err := ingest.LoadForAttempt(ctx, db.worker, job)
			if err != nil {
				return err
			}
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
			err = attempt.Run(func(tx pgx.Tx) (ingest.Decision, error) {
				_, err := tx.Exec(ctx, "INSERT INTO app.effects(id) VALUES ($1)", id)
				return ingest.Completed(outcome, ""), err
			})
			result <- err
			return err
		})
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return func() {
			close(release)
			select {
			case err := <-result:
				if outcome == "stale" && !errors.Is(err, ingest.ErrAttempt) {
					t.Fatalf("old attempt returned %v", err)
				}
				if outcome == "applied" {
					check(t, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}, finish
	}
	releaseOld, stopOld := pause("stale")
	if mode == "retried" {
		db.exec(t, "UPDATE app.river_job SET state='discarded',finalized_at=now() WHERE state='running'")
	} else {
		db.exec(t, "DELETE FROM app.river_job WHERE state='running'")
	}
	got, err := ingest.Redrive(ctx, operator, scope, retry(id))
	check(t, err)
	if got.Decision != mode {
		t.Fatalf("unexpected recovery %v", got)
	}
	releaseNew, stopNew := pause("applied")
	releaseOld()
	stopOld()
	db.assert(t, `SELECT e.state='pending' AND j.state='running' AND j.attempt=$2 AND j.id=$3
 AND NOT EXISTS(SELECT FROM app.effects WHERE id=$1)
 FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id WHERE e.id=$1`, id, map[string]int{"retried": 3, "replaced": 1}[mode], got.RiverJobID)
	releaseNew()
	pgtest.AwaitSQL(t, db.admin, 10*time.Second, 20*time.Millisecond, `SELECT e.state='completed' AND e.outcome='applied' AND j.state='completed'
 AND EXISTS(SELECT FROM app.effects WHERE id=$1)
 FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id WHERE e.id=$1`, id)
	stopNew()
}
