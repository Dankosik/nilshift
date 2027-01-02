//go:build integration

package jobs_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/tests/fixtures/pgtest"
)

type releaseStock struct {
	ID int `json:"id"`
}

func (releaseStock) Kind() string { return "release_stock_v1" }
func (releaseStock) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: "stock", MaxAttempts: 1}
}

func releaseTx(ctx context.Context, tx pgx.Tx, arg releaseStock) error {
	_, err := tx.Exec(ctx, "UPDATE app.reservation SET releases=releases+1 WHERE id=$1 AND releases=0", arg.ID)
	return err
}

func released(ctx context.Context, tx pgx.Tx, arg releaseStock) (bool, error) {
	var ok bool
	err := tx.QueryRow(ctx, "SELECT releases=1 FROM app.reservation WHERE id=$1", arg.ID).Scan(&ok)
	return ok, err
}

type stockDB struct {
	admin  *pgx.Conn
	app    *pgxpool.Pool
	queue  *river.Client[pgx.Tx]
	worker postgres.Config
}

func prepareStock(t *testing.T, c *pgtest.Cluster, owner string) stockDB {
	t.Helper()
	c.Prepare(t, owner, "app,worker")
	opts := jobsmigrate.AppProducer(owner, migrate.Input{FS: fstest.MapFS{
		"00001_river.sql":   {Data: []byte(pgtest.ReadSQL(t, "internal/platform/jobs/jobsmigrate/schema.sql"))},
		"00002_enqueue.sql": {Data: []byte(pgtest.ReadSQL(t, "internal/platform/jobs/jobsmigrate/enqueue_app.sql"))},
		"00003_stock.sql": {Data: []byte(fmt.Sprintf(`-- +goose Up
			CREATE TABLE app.reservation(id integer PRIMARY KEY, releases integer NOT NULL DEFAULT 0);
			GRANT INSERT(id) ON app.reservation TO %s;
			GRANT SELECT, UPDATE(releases) ON app.reservation TO %s;`,
			pgx.Identifier{owner + "_app"}.Sanitize(), pgx.Identifier{owner + "_worker"}.Sanitize()))},
	}})
	opts.Config = c.Config(owner + "_migrator")
	_, err := migrate.Run(t.Context(), opts)
	check(t, err)
	admin, err := pgx.Connect(t.Context(), c.AdminDSN(owner))
	check(t, err)
	t.Cleanup(func() { _ = admin.Close(t.Context()) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	app, err := postgres.NewPool(ctx, owner, c.Config(owner+"_app"))
	check(t, err)
	t.Cleanup(app.Close)
	queue, err := enqueue.NewInserter()
	check(t, err)
	return stockDB{admin, app, queue, c.Config(owner + "_worker")}
}

func stockPool(t *testing.T, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, cfg.Database, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func (db stockDB) reserve(t *testing.T, id int) int64 {
	t.Helper()
	ctx := t.Context()
	var job int64
	check(t, pgx.BeginFunc(ctx, db.app, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "INSERT INTO app.reservation(id) VALUES ($1)", id); err != nil {
			return err
		}
		ins, err := db.queue.InsertTx(ctx, tx, releaseStock{ID: id}, nil)
		if err == nil {
			job = ins.Job.ID
		}
		return err
	}))
	return job
}

func (db stockDB) checkRelease(t *testing.T, job int64, id int, state string, attempt, releases int) time.Time {
	t.Helper()
	if state == "completed" {
		pgtest.AwaitSQL(t, db.admin, 8*time.Second, 20*time.Millisecond,
			"SELECT state IN ('completed','discarded','cancelled') AND attempt=$2 FROM app.river_job WHERE id=$1", job, attempt)
	}
	var actual string
	var count, n int
	var at time.Time
	check(t, db.admin.QueryRow(t.Context(), `SELECT j.state,j.attempt,j.attempted_at,r.releases
		FROM app.river_job j JOIN app.reservation r ON r.id=(j.args->>'id')::int WHERE j.id=$1 AND r.id=$2`,
		job, id).Scan(&actual, &count, &at, &n))
	t.Logf("%s job=%d reservation=%d state=%s attempt=%d attempted_at=%s releases=%d",
		db.worker.Database, job, id, actual, count, at.Format(time.RFC3339Nano), n)
	if actual != state || count != attempt || n != releases {
		t.Fatalf("want state=%s attempt=%d releases=%d", state, attempt, releases)
	}
	return at
}

func startStockWorker(t *testing.T, run func(context.Context) error) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("stock worker: %v", err)
		}
	})
	t.Cleanup(stop)
	return stop
}

func TestWorkerRestart(t *testing.T) {
	db := prepareStock(t, pgtest.Start(t), "warehouse")
	for i, mode := range []string{"reuse", "rebuild", "borrowed", "managed"} {
		t.Run(mode, func(t *testing.T) {
			id := i + 1
			job := db.reserve(t, id)
			first := stockPool(t, db.worker)
			r := jobs.NewRegistry()
			r.SetStopBudget(100*time.Millisecond, 5*time.Second)
			updated := make(chan struct{})
			var once sync.Once
			jobs.RegisterLocal(r, 1, func(ctx context.Context, tx pgx.Tx, arg releaseStock) error {
				if err := releaseTx(ctx, tx, arg); err != nil {
					return err
				}
				once.Do(func() {
					close(updated)
					<-ctx.Done()
				})
				return ctx.Err()
			}, released)
			check(t, r.Validate())
			stop := startStockWorker(t, func(ctx context.Context) error { return jobs.Run(ctx, first, r) })
			select {
			case <-updated:
			case <-time.After(8 * time.Second):
				t.Fatal("release did not start")
			}
			original := db.checkRelease(t, job, id, "running", 1, 0)
			stop()
			check(t, first.Ping(t.Context()))
			first.Close()
			db.checkRelease(t, job, id, "available", 0, 0)

			var next *pgxpool.Pool
			if mode != "managed" {
				next = stockPool(t, db.worker)
			}
			if mode == "rebuild" {
				r = jobs.NewRegistry()
				jobs.RegisterLocal(r, 1, releaseTx, released)
			}
			check(t, r.Validate())
			assemble := func(context.Context, *pgxpool.Pool, *proc.Scope) (*jobs.Registry, error) { return r, nil }
			finish := startStockWorker(t, func(ctx context.Context) error {
				switch mode {
				case "managed":
					opts := worker.Options{Owner: "warehouse", ServiceName: "warehouse-jobs", Postgres: db.worker}
					return (jobs.Runner{}).RunManaged(ctx, opts, assemble)
				case "borrowed":
					return (jobs.Runner{}).RunWithPool(ctx, next, assemble)
				default:
					return jobs.Run(ctx, next, r)
				}
			})
			if db.checkRelease(t, job, id, "completed", 1, 1).Equal(original) {
				t.Fatal("reused the interrupted attempt timestamp")
			}
			check(t, pgx.BeginFunc(t.Context(), db.admin, func(tx pgx.Tx) error {
				_, err := db.queue.JobRetryTx(t.Context(), tx, job)
				return err
			}))
			db.checkRelease(t, job, id, "completed", 2, 1)
			finish()
			if next != nil {
				check(t, next.Ping(t.Context()))
			}
		})
	}
}

func TestConcurrentLocalRuns(t *testing.T) {
	c := pgtest.Start(t)
	north, south := prepareStock(t, c, "north"), prepareStock(t, c, "south")
	r := jobs.NewRegistry()
	jobs.RegisterLocal(r, 1, releaseTx, released)
	check(t, r.Validate())
	startRunner(t, stockPool(t, north.worker), jobs.Runner{}, r, false)
	startRunner(t, stockPool(t, south.worker), jobs.Runner{}, r, false)
	a, b := north.reserve(t, 41), south.reserve(t, 42)
	if a != b {
		t.Fatalf("expected same job ID in both databases, got %d and %d", a, b)
	}
	north.checkRelease(t, a, 41, "completed", 1, 1)
	south.checkRelease(t, b, 42, "completed", 1, 1)
}

type onStockCommit func(*pgx.Conn)

func (f onStockCommit) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		f(conn)
	}
	return ctx
}

func (onStockCommit) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestLocalCommitConfirmation(t *testing.T) {
	c := pgtest.Start(t)
	db := prepareStock(t, c, "warehouse")
	for i, tc := range []struct {
		name            string
		change          string
		proofs          int32
		outcome, reason string
	}{
		{"confirmed", "", 1, "success", ""},
		{"missing_effect", "UPDATE app.reservation SET releases=0 WHERE id=(SELECT (args->>'id')::int FROM app.river_job WHERE id=$1)", 1, "failed", "job_commit_unknown"},
		{"different_attempt", "UPDATE app.river_job SET attempted_at=attempted_at+interval '1 second' WHERE id=$1", 0, "failed", "job_commit_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := oteltest.CaptureLogs(t)
			gate := c.Gate(t, "warehouse_worker")
			cfg := stockPool(t, gate.Config).Config()
			socket := make(chan net.Conn, 1)
			var writer atomic.Pointer[pgx.Conn]
			cfg.ConnConfig.Tracer = onStockCommit(func(conn *pgx.Conn) {
				if writer.CompareAndSwap(conn, nil) {
					gate.Hold()
					socket <- conn.PgConn().Conn()
				}
			})
			pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
			check(t, err)
			t.Cleanup(pool.Close)
			check(t, postgrestest.PrepareWriters(t.Context(), pool, 3))
			r := jobs.NewRegistry()
			var proofs atomic.Int32
			jobs.RegisterLocal(r, 1, func(ctx context.Context, tx pgx.Tx, arg releaseStock) error {
				writer.Store(tx.Conn())
				return releaseTx(ctx, tx, arg)
			}, func(ctx context.Context, tx pgx.Tx, arg releaseStock) (bool, error) {
				proofs.Add(1)
				return released(ctx, tx, arg)
			})
			id := i + 51
			job := db.reserve(t, id)
			stop := startStockWorker(t, func(ctx context.Context) error { return jobs.Run(ctx, pool, r) })
			t.Cleanup(gate.Release)
			select {
			case client := <-socket:
				gate.Wait(t)
				db.checkRelease(t, job, id, "completed", 1, 1)
				if tc.change != "" {
					changed, err := db.admin.Exec(t.Context(), tc.change, job)
					check(t, err)
					if changed.RowsAffected() != 1 {
						t.Fatal("expected to invalidate one piece of commit evidence")
					}
				}
				check(t, client.Close())
				gate.Release()
			case <-time.After(8 * time.Second):
				t.Fatal("local transaction did not reach commit")
			}
			stop()
			checkAttemptLog(t, logs.String(), job, tc.outcome, tc.reason)
			t.Logf("job=%d outcome=%s reason=%s confirmations=%d", job, tc.outcome, tc.reason, proofs.Load())
			if got := proofs.Load(); got != tc.proofs {
				t.Fatalf("confirmation calls = %d, want %d", got, tc.proofs)
			}
		})
	}
}
