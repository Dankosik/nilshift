//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/tests/fixtures/pgtest"
)

type lockHistoryOnBegin func(context.Context)

func (lock lockHistoryOnBegin) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "begin") {
		lock(ctx)
	}
	return ctx
}

func (lockHistoryOnBegin) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type checkDue struct{}

func (checkDue) Kind() string                 { return "check_due_v1" }
func (checkDue) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "parcels"} }

type reconcilePickup struct{}

func (reconcilePickup) Kind() string                 { return "pickup_v1" }
func (reconcilePickup) KindAliases() []string        { return []string{"pickup"} }
func (reconcilePickup) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: "pickups"} }

func warehouseRegistry(pool *pgxpool.Pool, queue string) *jobs.Registry {
	r := jobs.NewRegistry()
	jobs.Periodic[checkDue](r, time.Second)
	jobs.Declare[reconcilePickup](r)
	switch queue {
	case "parcels":
		jobs.RegisterLocal(r, pool, 1,
			func(ctx context.Context, tx pgx.Tx, _ checkDue) error {
				_, err := tx.Exec(ctx, "UPDATE app.parcel SET expired=true WHERE due<=now() AND NOT expired")
				return err
			},
			func(ctx context.Context, tx pgx.Tx, _ checkDue) (bool, error) {
				var done bool
				err := tx.QueryRow(ctx, "SELECT bool_and(expired) FROM app.parcel WHERE due<=now()").Scan(&done)
				return done, err
			})
	case "pickups":
		jobs.RegisterWorker(r, 1, river.WorkFunc(func(context.Context, *river.Job[reconcilePickup]) error { return nil }))
	}
	return r
}

func TestWarehouseLeaderScheduleAndStartup(t *testing.T) {
	c := pgtest.Start(t)
	c.Prepare(t, "warehouse", "worker")
	schema, err := os.ReadFile("../../../internal/platform/jobs/migrate/schema.sql")
	check(t, err)
	_, err = migrate.Run(t.Context(), migrate.Options{
		Owner: "warehouse", Roles: []string{"worker"}, Config: c.Config("warehouse_migrator"),
		Base: migrate.Input{FS: fstest.MapFS{
			"00001_river.sql": {Data: schema},
			"00002_parcel.sql": {Data: []byte(`-- +goose Up
				CREATE TABLE app.parcel(due timestamptz NOT NULL, expired boolean NOT NULL DEFAULT false);
				GRANT SELECT,UPDATE(expired) ON app.parcel TO warehouse_worker;`)},
		}},
		River: jobsmigrate.Apply, Checks: []migrate.Check{{Name: "river.worker", SQL: jobsmigrate.VerifyWorkerOnlySQL}},
	})
	check(t, err)
	db, err := pgx.Connect(t.Context(), c.AdminDSN("warehouse"))
	check(t, err)
	defer func() { _ = db.Close(t.Context()) }()
	opts := worker.Options{Owner: "warehouse", ServiceName: "warehouse-jobs", Postgres: c.Config("warehouse_worker"), StartupTimeout: time.Second}
	opts.Postgres.LockTimeoutMillis = 3000
	opts.Postgres.StatementTimeoutMillis = 5000
	t.Run("validation_query_failure", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		tx, err := db.Begin(ctx)
		check(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		cfg, err := pgxpool.ParseConfig(c.DSN("warehouse_migrator"))
		check(t, err)
		cfg.ConnConfig.RuntimeParams["lock_timeout"] = "75ms"
		cfg.ConnConfig.Tracer = lockHistoryOnBegin(func(ctx context.Context) {
			_, err := tx.Exec(ctx, "LOCK app.river_migration IN ACCESS EXCLUSIVE MODE")
			check(t, err)
		})
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		check(t, err)
		defer pool.Close()
		err = jobsmigrate.Apply(ctx, pool)
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || pg.Code != pgerrcode.LockNotAvailable || errors.Is(err, migrate.ErrPostconditions) {
			t.Fatalf("validation lock timeout = %v", err)
		}
	})
	t.Run("misrouted_retained_kind", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `INSERT INTO app.river_job(queue,kind,args,max_attempts)
			VALUES('pickups','check_due_v1','{}',1)`)
		check(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err = (jobs.Runner{}).RunManaged(ctx, opts, func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
			return warehouseRegistry(pool, "pickups"), nil
		})
		if !errors.Is(err, jobs.ErrUnknownKind) {
			t.Fatalf("misrouted retained job returned %v", err)
		}
		assertDiagnostic(t, db, "SELECT attempt=0 AND state='available' FROM app.river_job")
		_, err = db.Exec(t.Context(), "TRUNCATE app.river_job")
		check(t, err)
	})
	t.Run("startup_timeout_cancels_river", func(t *testing.T) {
		tx, err := db.Begin(t.Context())
		check(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		_, err = tx.Exec(t.Context(), "LOCK app.river_queue IN ACCESS EXCLUSIVE MODE")
		check(t, err)
		var released bool
		err = (jobs.Runner{}).RunManaged(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool, life *proc.Scope) (*jobs.Registry, error) {
			if err := life.OnClose(func(context.Context) error { released = true; return errors.New("release failed") }); err != nil {
				return nil, err
			}
			return warehouseRegistry(pool, "pickups"), nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || !released || t.Context().Err() != nil {
			t.Fatalf("startup error %v closed %v", err, released)
		}
		if !errors.Is(err, worker.ErrStartupTimeout) {
			t.Fatalf("lost worker startup timeout: %v", err)
		}
		if !errors.Is(err, proc.ErrCleanup) || jobs.StartupReason(err) != "startup_timeout" {
			t.Fatalf("worker dropped startup or cleanup cause: %v", err)
		}
		assertNoLeader(t, db)
	})
	_, err = db.Exec(t.Context(), "TRUNCATE app.river_job,app.river_queue; INSERT INTO app.parcel(due) VALUES (now())")
	check(t, err)
	start := func(queue string) func() {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- (jobs.Runner{}).RunManaged(ctx, opts, func(_ context.Context, pool *pgxpool.Pool, _ *proc.Scope) (*jobs.Registry, error) {
				return warehouseRegistry(pool, queue), nil
			})
		}()
		stop := sync.OnceFunc(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("%s worker: %v", queue, err)
			}
		})
		t.Cleanup(stop)
		return stop
	}
	await := func(q string) {
		t.Helper()
		pgtest.AwaitSQL(t, db, 20*time.Second, 20*time.Millisecond, q)
	}
	logs := oteltest.CaptureLogs(t)
	_, err = db.Exec(t.Context(), `CREATE FUNCTION app.refuse_periodic() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'private_insert_canary'; END $$;
		CREATE CONSTRAINT TRIGGER refuse_periodic AFTER INSERT ON app.river_job
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.refuse_periodic()`)
	check(t, err)
	stopPickup := start("pickups")
	_, err = backoff.Retry(t.Context(), func() (bool, error) {
		if strings.Contains(logs.String(), `"msg":"river internal error"`) && strings.Contains(logs.String(), "PeriodicJobEnqueuer") {
			return true, nil
		}
		return false, errors.New("missing River insertion failure")
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(8*time.Second))
	check(t, err)
	if strings.Contains(logs.String(), "private_insert_canary") {
		t.Fatal("logged raw database error")
	}
	_, err = db.Exec(t.Context(), "DROP TRIGGER refuse_periodic ON app.river_job; DROP FUNCTION app.refuse_periodic()")
	check(t, err)
	await(`SELECT EXISTS(SELECT FROM app.river_job j CROSS JOIN app.river_leader l WHERE j.kind='check_due_v1'
		AND j.state='available' AND j.attempt=0 AND j.created_at>=l.elected_at)
		AND NOT EXISTS(SELECT FROM app.river_queue WHERE name='parcels')`)
	_, err = db.Exec(t.Context(), `INSERT INTO app.river_job(queue,kind,args,max_attempts) VALUES('pickups','pickup','{}',1)`)
	check(t, err)
	await("SELECT EXISTS(SELECT FROM app.river_job WHERE kind='pickup' AND state='completed')")
	stopParcel := start("parcels")
	await(`SELECT (SELECT expired FROM app.parcel) AND EXISTS(SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='check_due_v1' AND j.state='completed' AND j.attempted_by[1]<>l.leader_id)`)
	stopPickup()
	await(`SELECT count(*)>=2 FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='check_due_v1' AND j.created_at>=l.elected_at+interval '1 second'
		AND j.state='completed' AND j.attempted_by[1]=l.leader_id`)
	stopPickup = start("pickups")
	stopParcel()
	await(`SELECT EXISTS(SELECT FROM app.river_job j CROSS JOIN app.river_leader l
		WHERE j.kind='check_due_v1' AND j.created_at>=l.elected_at AND j.state='available' AND j.attempt=0)
		AND EXISTS(SELECT FROM app.river_job WHERE kind='pickup' AND state='completed')`)
	stopPickup()
}
