//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func testSupersededReport(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	queueReportAndReceipt(t, db)
	_, err := db.Exec(ctx, "DELETE FROM app.river_job WHERE kind='mail_send_v1'; UPDATE app.river_job SET state='available', scheduled_at=now()")
	check(t, err)
	var target exportworker.ExhaustedAttempt
	check(t, db.QueryRow(ctx, "SELECT export_id,tenant_id,user_id,river_job_id FROM app.export_runs").
		Scan(&target.ExportID, &target.Owner.TenantID, &target.Owner.UserID, &target.JobID))
	target.Attempt = 1
	reports := exportworker.Workers[struct{}]{
		Pool: pool, Concurrency: 1,
		Profile: exportjob.Profile[struct{}]{
			Queue: "exports", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
			Validate: func(struct{}) bool { return true },
		},
		LockPermission: func(context.Context, pgx.Tx, exportjob.Actor, struct{}) (bool, error) { return true, nil },
	}
	start := func(data string) (chan struct{}, func()) {
		t.Helper()
		active, release := make(chan struct{}), make(chan struct{})
		w := reports
		w.Snapshot = exportworker.PostgresSnapshot(pool, func(ctx context.Context, _ pgx.Tx, _ exportjob.Actor, _ struct{}, dst io.Writer) error {
			close(active)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
			}
			_, err := io.WriteString(dst, data)
			return err
		})
		r := jobs.NewRegistry()
		check(t, w.Register(r))
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			defer close(done)
			done <- jobs.Run(run, pool, r)
		}()
		shutdown := func() { stop(); check(t, <-done) }
		t.Cleanup(shutdown)
		select {
		case <-active:
		case err := <-done:
			t.Fatalf("worker stopped before snapshot: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return release, shutdown
	}
	first, stopFirst := start("old")
	_, err = db.Exec(ctx, "UPDATE app.river_job SET state='discarded',finalized_at=now() WHERE id=$1", target.JobID)
	check(t, err)
	check(t, reports.Reconcile(ctx, nil))
	check(t, reports.RetryExhausted(ctx, target, func(context.Context, pgx.Tx, struct{}) error { return nil }))
	second, _ := start("new")
	close(first)
	stopFirst()
	var state string
	check(t, db.QueryRow(ctx, "SELECT state FROM app.river_job WHERE id=$1", target.JobID).Scan(&state))
	close(second)
	if state != "running" {
		t.Fatalf("old worker changed the approved attempt to %s", state)
	}
	pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond, `SELECT status='succeeded' AND result_bytes=convert_to('new','UTF8')
		AND state='completed' AND attempt=2 FROM app.export_runs JOIN app.river_job ON id=river_job_id`)
}

func testExhaustedReport(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(ctx, sql)
		check(t, err)
	}
	queueReportAndReceipt(t, db)
	exec(`CREATE TABLE app.hours AS SELECT tenant_id,user_id,8 AS hours,true AS allowed FROM app.export_runs;
		ALTER TABLE app.hours ADD COLUMN lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL;
		GRANT SELECT, UPDATE(lock_anchor) ON app.hours TO reports_worker;
		CREATE TABLE app.reviews(export_id uuid, attempt int, failed_at timestamptz NOT NULL,
			approved_at timestamptz DEFAULT clock_timestamp(), PRIMARY KEY(export_id,attempt));
		GRANT INSERT ON app.reviews TO reports_worker;
		ALTER TABLE app.export_runs ADD CONSTRAINT publication_unavailable CHECK (status<>'succeeded');
		UPDATE app.river_job SET state='available', scheduled_at=now() WHERE kind='generate_export'`)
	var target exportworker.ExhaustedAttempt
	check(t, db.QueryRow(ctx, "SELECT export_id,tenant_id,user_id,river_job_id FROM app.export_runs").
		Scan(&target.ExportID, &target.Owner.TenantID, &target.Owner.UserID, &target.JobID))
	target.Attempt = 1
	reports := exportworker.Workers[struct{}]{
		Pool: pool, Every: time.Second,
		Profile: exportjob.Profile[struct{}]{
			Queue: "exports", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: 2 * time.Hour,
			Validate: func(struct{}) bool { return true },
		},
		LockPermission: func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, _ struct{}) (bool, error) {
			var allowed bool
			err := tx.QueryRow(ctx, "SELECT allowed FROM app.hours WHERE tenant_id=$1 AND user_id=$2 FOR SHARE", a.TenantID, a.UserID).Scan(&allowed)
			return allowed, err
		},
		Snapshot: exportworker.PostgresSnapshot(pool, func(ctx context.Context, tx pgx.Tx, a exportjob.Actor, _ struct{}, dst io.Writer) error {
			var hours int
			if err := tx.QueryRow(ctx, "SELECT hours FROM app.hours WHERE tenant_id=$1 AND user_id=$2 AND allowed", a.TenantID, a.UserID).Scan(&hours); err != nil {
				return err
			}
			_, err := fmt.Fprintf(dst, "hours\n%d\n", hours)
			return err
		}),
	}
	registerMail, sink := reportMail(t)
	registry := jobs.NewRegistry()
	check(t, reports.Register(registry))
	check(t, registerMail(registry, pool))
	startRunner(t, pool, jobs.Runner{}, registry, false)
	awaitFailure := func(attempt int) {
		t.Helper()
		pgtest.AwaitSQL(t, db, 8*time.Second, 20*time.Millisecond, `SELECT e.status='failed' AND e.failure_code='attempts_exhausted'
			AND j.state='discarded' AND j.attempt=$1 AND j.max_attempts=$1 AND e.result_bytes IS NULL
			AND EXISTS (SELECT FROM app.mail_deliveries WHERE status='sent')
			FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id`, attempt)
	}
	awaitFailure(1)
	approve := func(ctx context.Context, tx pgx.Tx, _ struct{}) error {
		_, err := tx.Exec(ctx, `INSERT INTO app.reviews(export_id,attempt,failed_at)
			SELECT export_id, $2, finalized_at FROM app.export_runs WHERE export_id=$1`, target.ExportID, target.Attempt)
		return err
	}
	for _, owner := range []exportjob.Actor{
		{TenantID: uuid.NewV7().String(), UserID: target.Owner.UserID},
		{TenantID: target.Owner.TenantID, UserID: uuid.NewV7().String()},
	} {
		foreign := target
		foreign.Owner = owner
		if err := reports.RetryExhausted(ctx, foreign, approve); !errors.Is(err, exportworker.ErrRetryConflict) {
			t.Fatalf("foreign owner: %v", err)
		}
	}
	denied := errors.New("original snapshot required")
	decline := func(context.Context, pgx.Tx, struct{}) error { return denied }
	wrongJob := target
	check(t, db.QueryRow(ctx, "SELECT river_job_id FROM app.mail_deliveries").Scan(&wrongJob.JobID))
	if err := reports.RetryExhausted(ctx, wrongJob, decline); !errors.Is(err, exportworker.ErrRetryConflict) {
		t.Fatalf("mail job: %v", err)
	}
	exec(`UPDATE app.river_job SET args=args||'{"other":true}' WHERE kind='generate_export'`)
	if err := reports.RetryExhausted(ctx, target, approve); !errors.Is(err, exportworker.ErrRetryConflict) {
		t.Fatalf("changed job arguments: %v", err)
	}
	exec("UPDATE app.river_job SET args=args-'other' WHERE kind='generate_export'")
	exec("UPDATE app.export_runs SET failure_code='execution_lost'")
	if err := reports.RetryExhausted(ctx, target, approve); !errors.Is(err, exportworker.ErrRetryConflict) {
		t.Fatalf("lost execution: %v", err)
	}
	exec("UPDATE app.export_runs SET failure_code='attempts_exhausted'")
	incompatible := reports
	incompatible.Profile.IntentVersion++
	if err := incompatible.RetryExhausted(ctx, target, approve); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("unsupported filter: %v", err)
	}
	exec("UPDATE app.hours SET allowed=false")
	if err := reports.RetryExhausted(ctx, target, approve); !errors.Is(err, exportworker.ErrAccessRevoked) {
		t.Fatalf("revoked: %v", err)
	}
	exec("UPDATE app.hours SET allowed=true, hours=12")
	if err := reports.RetryExhausted(ctx, target, decline); !errors.Is(err, denied) {
		t.Fatalf("snapshot refusal: %v", err)
	}
	exec("ALTER TABLE app.export_runs ADD CONSTRAINT no_reopen CHECK(status<>'pending')")
	err := reports.RetryExhausted(ctx, target, approve)
	if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.ConstraintName != "no_reopen" {
		t.Fatalf("expected run update failure: %v", err)
	}
	assertDiagnostic(t, db, `SELECT NOT EXISTS(TABLE app.reviews) AND status='failed' AND state='discarded' AND max_attempts=1
		FROM app.export_runs JOIN app.river_job ON id=river_job_id`)
	exec("ALTER TABLE app.export_runs DROP CONSTRAINT no_reopen")
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- reports.RetryExhausted(ctx, target, approve) }()
	}
	var accepted int
	for range 2 {
		if err := <-results; err == nil {
			accepted++
		} else if !errors.Is(err, exportworker.ErrRetryConflict) {
			t.Errorf("concurrent recovery: %v", err)
		}
	}
	if accepted != 1 {
		t.Fatalf("accepted %d concurrent repairs", accepted)
	}
	awaitFailure(2)
	if err := reports.RetryExhausted(ctx, target, approve); !errors.Is(err, exportworker.ErrRetryConflict) {
		t.Fatalf("stale approval: %v", err)
	}
	exec("ALTER TABLE app.export_runs DROP CONSTRAINT publication_unavailable")
	target.Attempt = 2
	check(t, reports.RetryExhausted(ctx, target, approve))
	pgtest.AwaitSQL(t, db, 8*time.Second, 20*time.Millisecond, `SELECT e.status='succeeded' AND e.result_bytes=convert_to(E'hours\n12\n','UTF8')
		AND e.expires_at-e.finalized_at=interval '1 hour' AND e.snapshot_at>r.approved_at AND r.approved_at>r.failed_at
		AND j.state='completed' AND j.attempt=3 AND j.max_attempts=3
		FROM app.export_runs e JOIN app.river_job j ON j.id=e.river_job_id JOIN app.reviews r USING(export_id)
		WHERE e.export_id=$1 AND j.id=$2 AND r.attempt=2`, target.ExportID, target.JobID)
	assertDiagnostic(t, db, `SELECT (SELECT count(*) FROM app.reviews)=2 AND (SELECT count(*) FROM app.export_runs)=1
		AND (SELECT count(*) FROM app.river_job WHERE kind IN ('generate_export','mail_send_v1'))=2
		AND (SELECT count(*) FROM app.mail_deliveries)=1 AND status='sent' AND attempt_count=1 AND state='completed' AND attempt=1
		FROM app.mail_deliveries JOIN app.river_job ON id=river_job_id`)
	if got := len(sink.Messages()); got != 1 {
		t.Fatalf("SMTP accepted %d messages", got)
	}
}
