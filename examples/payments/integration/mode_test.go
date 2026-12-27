//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/demo"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestPollingDeadlineUpgrade(t *testing.T) {
	ctx := t.Context()
	c := pgtest.Start(t)
	c.Prepare(t, "payments", "app,worker")
	legacy := payments.LocalMigrations()
	legacy.Config = c.Config("payments_migrator")
	history := fstest.MapFS{}
	for _, file := range []string{"00001_river.sql", "00002_payment_review.sql", "00003_settlement_mode.sql"} {
		data, err := fs.ReadFile(legacy.Base.FS, "migrations/"+file)
		check(t, err)
		history[file] = &fstest.MapFile{Data: data}
	}
	legacy.Base = migrate.Input{FS: history}
	_, err := migrate.Run(ctx, legacy)
	check(t, err)
	db := connectAdmin(t, ctx, c.AdminDSN("payments"))
	_, err = db.Exec(ctx, `INSERT INTO app.payments
		(payment_id, tenant_id, principal_id, reservation_id, order_id, amount_minor, currency,
		 status, pay_by, provider_name, provider_charge_id, last_error_code, finalized_at,
		 decline_code, evidence_source, outcome_event_id)
		SELECT gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), 100, 'USD',
			status, now() + delay, 'stub', ref, reason, CASE WHEN status='declined' THEN now() END,
			CASE WHEN status='declined' THEN 'refused' END,
			CASE WHEN status='declined' THEN 'provider_direct' END,
			CASE WHEN status='declined' THEN gen_random_uuid() END
		FROM (VALUES
			('processing', interval '-1 minute', 'expired', NULL),
			('processing', interval '2 hours', 'active', 'payment_unconfirmed'),
			('processing', interval '-1 hour', 'review', 'payment_review'),
			('declined', interval '-2 hours', 'final', NULL)
		) AS old(status, delay, ref, reason)`)
	check(t, err)
	app := openPool(t, "payments", c.Config("payments_app"))
	worker := openWorkerPool(t, "payments", c.Config("payments_worker"))
	cmd := c.Migration(t, "..", "payments")
	check(t, app.Ping(ctx))
	writer, err := worker.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, writer) }()
	_, err = writer.Exec(ctx, "UPDATE app.payments SET inquiry_count=1 WHERE provider_charge_id='active'")
	check(t, err)
	proc := probe.StartProcess(t, probe.ProcessConfig{Dir: cmd.Dir, Env: cmd.Env}, cmd.Path)
	pgtest.AwaitSQLWhileRunning(t, db, proc, 5*time.Second, time.Millisecond, `SELECT EXISTS (
		SELECT FROM pg_locks WHERE relation='app.payments'::regclass
		AND mode='AccessExclusiveLock' AND NOT granted)`)
	check(t, postgres.CheckPredicate(ctx, app, "SELECT count(payment_id)=4 FROM app.payments"))
	if proc.Wait() == nil || strings.TrimSpace(proc.Stderr()) != "migration_failed" {
		t.Fatalf("upgrade under a competing write: %q", proc.Output())
	}
	check(t, writer.Commit(ctx))
	for _, want := range []string{"applied=3", "applied=0"} {
		out, err := c.Migration(t, "..", "payments").CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != want {
			t.Fatalf("upgrade returned %q, want %q: %v", out, want, err)
		}
		var preserved bool
		check(t, db.QueryRow(ctx, `SELECT count(*)=4 AND bool_and(CASE provider_charge_id
			WHEN 'review' THEN poll_until IS NULL AND last_error_code IS NOT DISTINCT FROM 'payment_review'
			WHEN 'final' THEN poll_until IS NULL AND status='declined'
			WHEN 'active' THEN inquiry_count=1 AND poll_until IS NOT DISTINCT FROM pay_by
			ELSE poll_until IS NOT DISTINCT FROM pay_by END)
			FROM app.payments`).Scan(&preserved))
		if !preserved {
			t.Fatal("upgrade changed a legacy polling window or reopened review")
		}
	}
}

func TestPaymentsSettlementMode(t *testing.T) {
	bin := t.TempDir()
	local := filepath.Join(bin, "local")
	events := filepath.Join(bin, "events")
	relay := filepath.Join(bin, "relay")
	runInDir(t, ".", "go", "build", "-o", local, "../cmd/worker")
	runInDir(t, ".", "go", "build", "-o", events, "../events/cmd/worker")
	runInDir(t, ".", "go", "build", "-o", relay, "../events/cmd/relay")

	for _, tc := range []struct {
		name             string
		mode, opposite   migrate.Options
		worker, wrong    string
		wantPublications int
	}{
		{"local", payments.LocalMigrations(), payments.EventsMigrations(), local, events, 0},
		{"events", payments.EventsMigrations(), payments.LocalMigrations(), events, local, 1},
	} {
		for _, installation := range []string{"fresh", "upgrade"} {
			t.Run(tc.name+"/"+installation, func(t *testing.T) {
				ctx := t.Context()
				cluster := pgtest.Start(t)
				cluster.Prepare(t, "payments", "app,worker")
				opts := tc.mode
				opts.Config = cluster.Config("payments_migrator")
				apply := func(plan migrate.Options, want int) {
					t.Helper()
					n, err := migrate.Run(ctx, plan)
					if err != nil || n != want {
						t.Fatalf("applied=%d, want %d, err=%v", n, want, err)
					}
				}
				if installation == "upgrade" {
					history := fstest.MapFS{}
					for _, file := range []string{"00001_river.sql", "00002_payment_review.sql"} {
						data, err := fs.ReadFile(opts.Base.FS, "migrations/"+file)
						check(t, err)
						history[file] = &fstest.MapFile{Data: data}
					}
					old := opts
					old.Base = migrate.Input{FS: history}
					old.Extra = nil
					apply(old, 2)
				} else {
					apply(opts, 7+tc.wantPublications)
				}

				db := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
				app := openPool(t, "payments", cluster.Config("payments_app"))
				worker := openWorkerPool(t, "payments", cluster.Config("payments_worker"))
				inserter, err := enqueue.NewInserter()
				check(t, err)
				queuePayment := func() string {
					t.Helper()
					id := uuid.NewV7().String()
					check(t, postgres.Transact(ctx, app, func(tx pgx.Tx) error {
						_, err := payenqueue.StartTx(ctx, tx, inserter, payenqueue.Spec{
							PaymentID: id, TenantID: uuid.NewV7().String(), PrincipalID: uuid.NewV7().String(),
							ReservationID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(),
							AmountMinor: 1200, Currency: "USD", PaymentToken: "tok_mode", PayBy: time.Now().Add(time.Hour),
						})
						return err
					}))
					return id
				}
				id := queuePayment()
				raw, err := json.Marshal(map[string]any{"Postgres": cluster.Config("payments_worker")})
				check(t, err)
				cfg := filepath.Join(t.TempDir(), "worker.yaml")
				check(t, os.WriteFile(cfg, raw, 0o600))
				start := func(binary string) *probe.Process {
					return probe.StartProcess(t, probe.ProcessConfig{Env: cleanPGEnv(os.Environ())}, binary, "-f", cfg)
				}
				refuse := func(binary, reason string) {
					t.Helper()
					proc := start(binary)
					timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					if err := proc.WaitContext(timeout); err == nil || !strings.Contains(proc.Stderr(), reason) {
						t.Fatalf("%s startup: %v, want %s, got %s", filepath.Base(binary), err, reason, proc.Output())
					}
					var untouched bool
					check(t, db.QueryRow(ctx, `SELECT p.status='pending' AND p.dispatch_count=0 AND p.inquiry_count=0
						AND (SELECT count(*)=1 AND bool_and(kind='payment_settle_v1' AND state='available'
							AND attempt=0 AND args->>'payment_id'=p.payment_id::text) FROM app.river_job)
						AND NOT EXISTS (SELECT FROM app.river_leader)
						FROM app.payments p WHERE payment_id=$1`, id).Scan(&untouched))
					if !untouched {
						t.Fatal("startup refusal changed the queue or attempted payment")
					}
				}
				if installation == "upgrade" {
					refuse(tc.worker, "job_startup_failed")
					apply(opts, 5+tc.wantPublications)
				}
				apply(opts, 0)
				if installation == "upgrade" {
					tag, err := db.Exec(ctx, `DELETE FROM migrations.applied_checksums
						WHERE version=(SELECT max(version_id) FROM migrations.goose_db_version)`)
					check(t, err)
					if tag.RowsAffected() != 1 {
						t.Fatal("expected one interrupted checksum write")
					}
				}
				other := tc.opposite
				other.Config = opts.Config
				if n, err := migrate.Run(ctx, other); n != 0 || !errors.Is(err, migrate.ErrHistory) {
					t.Errorf("opposite profile: applied=%d err=%v", n, err)
				}
				apply(opts, 0)
				refuse(tc.wrong, "job_access_check_failed")
				if tc.worker == local {
					refuse(relay, "job_access_check_failed")
				}
				for _, role := range []*pgxpool.Pool{app, worker} {
					_, err := role.Exec(ctx, "UPDATE app.settlement_mode SET mode=$1", filepath.Base(tc.wrong))
					if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.InsufficientPrivilege {
						t.Fatalf("runtime role changed settlement mode or unexpected error: %v", err)
					}
				}
				if installation == "fresh" {
					exec := func(sql string, args ...any) {
						t.Helper()
						_, err := db.Exec(ctx, sql, args...)
						check(t, err)
					}
					exec("GRANT UPDATE (intent_id) ON app.stripe_intents TO payments_worker")
					if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("mutable Stripe binding: applied=%d err=%v", n, err)
					}
					exec("REVOKE UPDATE (intent_id) ON app.stripe_intents FROM payments_worker")
					exec("REVOKE UPDATE (poll_until) ON app.payments FROM payments_worker")
					refuse(tc.worker, "job_access_check_failed")
					if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("missing poll grant: applied=%d err=%v", n, err)
					}
					exec("GRANT UPDATE (poll_until) ON app.payments TO payments_worker")
					exec(`REVOKE SELECT ON app.payments FROM payments_worker;
						GRANT SELECT(payment_id, tenant_id, reservation_id, order_id, amount_minor, currency,
							decline_code, outcome_event_id,
							payment_token, status, dispatch_count, inquiry_count, uncertain_since, provider_name,
							provider_charge_id, last_error_code, river_job_id, created_at, pay_by, poll_until)
							ON app.payments TO payments_worker`)
					check(t, payworker.CheckAccess(ctx, worker))
					for _, missing := range []string{"pay_by", "poll_until", "decline_code", "outcome_event_id"} {
						exec("REVOKE SELECT (" + missing + ") ON app.payments FROM payments_worker")
						if !errors.Is(payworker.CheckAccess(ctx, worker), jobs.ErrAccess) {
							t.Fatalf("worker accepted missing SELECT(%s)", missing)
						}
						exec("GRANT SELECT (" + missing + ") ON app.payments TO payments_worker")
						check(t, payworker.CheckAccess(ctx, worker))
					}
					exec("GRANT SELECT ON app.payments TO payments_worker")
					exec("REVOKE INSERT ON app.payment_disputes FROM payments_worker")
					refuse(tc.worker, "job_access_check_failed")
					if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("missing dispute grant: applied=%d err=%v", n, err)
					}
					exec("GRANT INSERT ON app.payment_disputes TO payments_worker")
					exec("REVOKE SELECT ON app.settlement_mode FROM payments_worker")
					refuse(tc.worker, "job_access_check_failed")
					exec("GRANT SELECT ON app.settlement_mode TO payments_worker")
					exec("GRANT UPDATE (mode) ON app.settlement_mode TO payments_app")
					refuse(tc.worker, "job_access_check_failed")
					exec("REVOKE UPDATE (mode) ON app.settlement_mode FROM payments_app")
					exec("DELETE FROM app.settlement_mode")
					refuse(tc.worker, "job_access_check_failed")
					if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("missing mode: applied=%d err=%v", n, err)
					}
					exec("ALTER TABLE app.settlement_mode RENAME TO original_mode")
					exec(`CREATE TABLE app.settlement_mode (mode text);
						GRANT SELECT ON app.settlement_mode TO payments_worker;
						INSERT INTO app.settlement_mode VALUES ('unknown')`)
					refuse(tc.worker, "job_access_check_failed")
					exec("UPDATE app.settlement_mode SET mode=$1", tc.name)
					exec("INSERT INTO app.settlement_mode VALUES ($1)", tc.name)
					refuse(tc.worker, "job_access_check_failed")
					exec("DROP TABLE app.settlement_mode; ALTER TABLE app.original_mode RENAME TO settlement_mode")
					exec("INSERT INTO app.settlement_mode (mode) VALUES ($1)", tc.name)
					apply(opts, 0)
				}

				verifyMismatchedWorker(t, worker, tc.name, id)
				proc := start(tc.worker)
				awaitSQLOrDone(t, ctx, db, proc.Done(), proc.Wait, 15*time.Second, 25*time.Millisecond,
					`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, id)
				check(t, proc.Stop())
				var settled bool
				check(t, db.QueryRow(ctx, `SELECT p.dispatch_count=1 AND f.event_id=p.outcome_event_id AND f.outcome=p.status
					AND j.state='completed' AND j.attempt=1
					AND (SELECT count(*)=$2 AND count(*) FILTER (WHERE args->>'event_id'=p.outcome_event_id::text
						AND queue='publish')=$2 FROM app.river_job WHERE kind='publish_event_v1')
					FROM app.payments p JOIN app.payment_facts f USING (payment_id)
					JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, id, tc.wantPublications).Scan(&settled))
				if !settled {
					t.Fatal("unexpected fact, publication obligation or payment job after recovery")
				}
				verifyWorkerRecovery(t, db, app, worker, tc.name, queuePayment)
			})
		}
	}
}

func verifyMismatchedWorker(t *testing.T, pool *pgxpool.Pool, mode, id string) {
	t.Helper()
	gw := newStubGateway()
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		return demo.Gateway{}.Charge(t.Context(), req)
	}
	gw.statusFn = demo.Gateway{}.Status
	wrong := jobregistry.PaymentWorker
	if mode == "events" {
		wrong = payworker.LocalWorker
	}
	mismatch, err := wrong(t.Context(), pool, 1, gw)
	check(t, err)
	startup, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := jobs.Run(startup, pool, mismatch); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("mismatched worker returned %v, want access refusal", err)
	}
	if charges, statuses := gw.counts(id); charges != 0 || statuses != 0 {
		t.Fatalf("mismatched worker called Charge=%d Status=%d", charges, statuses)
	}
}

func verifyWorkerRecovery(t *testing.T, db *pgx.Conn, appPool, pool *pgxpool.Pool, mode string, queuePayment func() string) {
	t.Helper()
	ctx := t.Context()
	id := queuePayment()
	var jobID int64
	check(t, db.QueryRow(ctx, `UPDATE app.river_job SET max_attempts=1
		WHERE kind='payment_settle_v1' AND args->>'payment_id'=$1 RETURNING id`, id).Scan(&jobID))
	paymentSvc, err := svc.New(appPool)
	check(t, err)
	var owner svc.Actor
	check(t, db.QueryRow(ctx, "SELECT tenant_id::text, principal_id::text FROM app.payments WHERE payment_id=$1", id).
		Scan(&owner.TenantID, &owner.PrincipalID))
	handler, err := app.Mount(service.LocalConfig{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, paymentSvc, owner)
	check(t, err)
	api := httptest.NewServer(handler)
	defer api.Close()
	waitReady(t, api.URL)

	gw := newStubGateway()
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		if req.PaymentID == id {
			return payworker.ChargeResult{}, errors.New("charge accepted but reply lost")
		}
		return demo.Gateway{}.Charge(ctx, req)
	}
	gw.statusFn = func(_ context.Context, key string) (payworker.ChargeResult, bool, error) {
		return payworker.ChargeResult{
			Status: payworker.StatusSucceeded, ProviderName: "stub", ProviderChargeID: "ref_" + key,
		}, key == id, nil
	}
	matching := payworker.LocalWorker
	if mode == "events" {
		matching = jobregistry.PaymentWorker
	}
	r, err := matching(ctx, pool, 1, gw)
	check(t, err)
	probe := make(chan func(context.Context) bool, 1)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Runner{BeforeIntake: func(_ context.Context, ready func(context.Context) bool) error {
			probe <- ready
			return nil
		}}.Run(ctx, pool, r)
	})
	await := func(query string, args ...any) {
		t.Helper()
		awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond, query, args...)
	}
	await(`SELECT state='discarded' AND attempt=1 FROM app.river_job WHERE id=$1`, jobID)
	var ready func(context.Context) bool
	select {
	case ready = <-probe:
	default:
		t.Fatal("worker processed a payment without exposing its readiness signal")
	}
	pid := os.Getpid()
	assertReady := func(want bool) {
		t.Helper()
		if got := ready(ctx); got != want || os.Getpid() != pid {
			t.Fatalf("worker PID %d readiness=%t, want %t on PID %d", os.Getpid(), got, want, pid)
		}
	}
	access := func(sql string, want bool) {
		t.Helper()
		_, err := db.Exec(ctx, sql)
		check(t, err)
		assertReady(want)
	}
	denied := func(err error) {
		t.Helper()
		if !postgres.IsInsufficientPrivilege(err) {
			t.Fatalf("expected PostgreSQL insufficient privilege, got %v", err)
		}
	}
	assertReady(true)
	access("REVOKE SELECT ON app.settlement_mode FROM payments_worker", false)
	_, err = pool.Exec(ctx, "SELECT mode FROM app.settlement_mode")
	denied(err)
	if mode == "events" {
		err = payworker.CheckEventsMode(ctx, pool)
		denied(err)
		if !errors.Is(err, jobs.ErrAccess) || err.Error() != jobs.ErrAccess.Error() {
			t.Fatalf("unsafe mode access error: %v", err)
		}
	}
	access("GRANT SELECT ON app.settlement_mode TO payments_worker", true)
	access("GRANT UPDATE (mode) ON app.settlement_mode TO payments_worker", false)
	access("REVOKE UPDATE (mode) ON app.settlement_mode FROM payments_worker", true)

	access("REVOKE UPDATE (poll_until) ON app.payments FROM payments_worker", false)
	var isolated bool
	check(t, pool.QueryRow(ctx, `SELECT NOT has_column_privilege('app.payments','poll_until','UPDATE')
		AND has_column_privilege('app.payments','status','UPDATE')
		AND has_column_privilege('app.payments','poll_until','SELECT')`).Scan(&isolated))
	if !isolated {
		t.Fatal("expected only polling deadline writes to be denied")
	}
	const update = "UPDATE app.payments SET poll_until=poll_until WHERE false"
	_, err = pool.Exec(ctx, update)
	denied(err)
	waitReady(t, api.URL)
	assertPayment(t, api.URL+"/v1/payments/"+id, "processing", "1")
	access("GRANT UPDATE (poll_until) ON app.payments TO payments_worker", true)
	_, err = pool.Exec(ctx, update)
	check(t, err)
	if charges, statuses := gw.counts(id); charges != 1 || statuses != 0 {
		t.Fatalf("readiness changed gateway calls, got Charge=%d Status=%d", charges, statuses)
	}

	reconcile := func(via *pgxpool.Pool, state string) {
		t.Helper()
		var review int64
		err := postgres.Transact(ctx, via, func(tx pgx.Tx) error {
			inserted, err := paymentSvc.Inserter.InsertTx(ctx, tx, payenqueue.ReconcileArgs{PaymentID: id}, &river.InsertOpts{MaxAttempts: 1})
			if err == nil {
				review = inserted.Job.ID
			}
			return err
		})
		if state == "denied" {
			denied(err)
			return
		}
		check(t, err)
		await(`SELECT state::text=$2 FROM app.river_job WHERE id=$1`, review, state)
	}
	wantPublications, inquiries := 0, 2
	if mode == "events" {
		wantPublications, inquiries = 1, 3
	}
	unsettled := func() {
		t.Helper()
		var held bool
		check(t, db.QueryRow(ctx, `SELECT status='uncertain' AND dispatch_count=1 AND river_job_id=$2
			AND outcome_event_id IS NULL AND NOT EXISTS (SELECT FROM app.payment_facts WHERE payment_id=$1)
			AND (SELECT count(*)=$3 FROM app.river_job WHERE kind='publish_event_v1')
			FROM app.payments WHERE payment_id=$1`, id, jobID, wantPublications).Scan(&held))
		if !held {
			t.Fatal("recovered access or failed reconciliation changed the original payment or committed a partial outcome")
		}
	}
	unsettled()
	access("REVOKE INSERT ON app.payment_facts FROM payments_worker", false)
	reconcile(pool, "discarded")
	access("GRANT INSERT ON app.payment_facts TO payments_worker", true)
	unsettled()
	access("REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM payments_worker", false)
	reconcile(pool, "denied")
	if mode == "events" {
		reconcile(appPool, "discarded")
	}
	access("GRANT USAGE ON SEQUENCE app.river_job_id_seq TO payments_worker", true)
	unsettled()
	access("REVOKE SELECT ON app.payment_facts FROM payments_worker", false)
	_, err = pool.Exec(ctx, "SELECT event_id FROM app.payment_facts LIMIT 0")
	denied(err)
	access("GRANT SELECT(event_id) ON app.payment_facts TO payments_worker", false)
	access("GRANT SELECT(payment_id) ON app.payment_facts TO payments_worker", true)
	_, err = pool.Exec(ctx, "SELECT provider_charge_id FROM app.payment_facts LIMIT 0")
	denied(err)
	reconcile(pool, "completed")
	access("GRANT SELECT ON app.payment_facts TO payments_worker", true)
	assertPayment(t, api.URL+"/v1/payments/"+id, "succeeded", "")
	var recovered bool
	check(t, db.QueryRow(ctx, `SELECT p.dispatch_count=1 AND p.inquiry_count=$3 AND p.river_job_id=$2
		AND p.evidence_source='provider_inquiry' AND f.provider_charge_id='ref_' || p.payment_id::text
		AND f.event_id=p.outcome_event_id AND f.tenant_id=p.tenant_id AND f.reservation_id=p.reservation_id
		AND f.order_id=p.order_id AND f.outcome=p.status
		AND (SELECT count(*)=$4 FROM app.river_job WHERE kind='publish_event_v1' AND queue='publish'
			AND args->>'event_id'=p.outcome_event_id::text)
		FROM app.payments p JOIN app.payment_facts f USING (payment_id) WHERE p.payment_id=$1`,
		id, jobID, inquiries, wantPublications).Scan(&recovered))
	if !recovered {
		t.Fatal("reconciliation lost the original payment, fact or publication identity")
	}
	control := queuePayment()
	await(`SELECT p.status='succeeded' AND p.dispatch_count=1 AND j.state='completed'
		AND j.attempted_by[1]=(SELECT attempted_by[1] FROM app.river_job WHERE id=$2)
		FROM app.payments p JOIN app.river_job j ON j.id=p.river_job_id WHERE p.payment_id=$1`, control, jobID)
	assertReady(true)
	check(t, stop())
	if ready(ctx) {
		t.Fatal("worker remained ready after shutdown")
	}
	if charges, statuses := gw.counts(id); charges != 1 || statuses != inquiries {
		t.Fatalf("matching worker called Charge=%d Status=%d, want 1/%d", charges, statuses, inquiries)
	}
	if charges, statuses := gw.counts(control); charges != 1 || statuses != 0 {
		t.Fatalf("control payment called Charge=%d Status=%d, want 1/0", charges, statuses)
	}
	if len(gw.chargeCalls) != 2 || len(gw.statusCalls) != 1 {
		t.Fatal("unexpected gateway calls outside the original and control payments")
	}
}
