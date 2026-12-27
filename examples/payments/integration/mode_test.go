//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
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

	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/demo"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payments "example.com/backend/internal/platform/paymentschema"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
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
					exec("REVOKE INSERT ON app.payment_disputes FROM payments_worker")
					refuse(tc.worker, "job_access_check_failed")
					if n, err := migrate.Run(ctx, opts); n != 0 || !errors.Is(err, migrate.ErrPostconditions) {
						t.Fatalf("missing dispute grant: applied=%d err=%v", n, err)
					}
					exec("GRANT INSERT ON app.payment_disputes TO payments_worker")
					exec("REVOKE SELECT ON app.settlement_mode FROM payments_worker")
					refuse(tc.worker, "job_access_check_failed")
					exec("GRANT SELECT ON app.settlement_mode TO payments_worker")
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
				verifyProviderCalls(t, db, worker, tc.name, queuePayment())
			})
		}
	}
}

func verifyProviderCalls(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, mode, id string) {
	t.Helper()
	ctx := t.Context()
	gw := newStubGateway()
	gw.chargeFn = func(req payworker.ChargeRequest) (payworker.ChargeResult, error) {
		return demo.Gateway{}.Charge(ctx, req)
	}
	gw.statusFn = demo.Gateway{}.Status
	matching, wrong := payworker.LocalWorker, jobregistry.PaymentWorker
	if mode == "events" {
		matching, wrong = wrong, matching
	}
	if r, err := wrong(ctx, pool, 1, gw); r != nil || !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("mismatched worker returned registry=%t, err=%v", r != nil, err)
	}
	if charges, statuses := gw.counts(id); charges != 0 || statuses != 0 {
		t.Fatalf("mismatched worker called Charge=%d Status=%d", charges, statuses)
	}
	r, err := matching(ctx, pool, 1, gw)
	check(t, err)
	done, runErr, stop := startBackground(t, ctx, func(ctx context.Context) error {
		return jobs.Run(ctx, pool, r)
	})
	awaitSQLOrDone(t, ctx, db, done, runErr, 15*time.Second, 25*time.Millisecond,
		`SELECT status='succeeded' FROM app.payments WHERE payment_id=$1`, id)
	check(t, stop())
	if charges, statuses := gw.counts(id); charges != 1 || statuses != 0 {
		t.Fatalf("matching worker called Charge=%d Status=%d", charges, statuses)
	}
}
