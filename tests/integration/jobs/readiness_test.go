//go:build integration

package jobs_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/worker"
	"example.com/backend/tests/fixtures/pgtest"
)

func (e *telemetryEnv) testReadiness(t *testing.T) {
	t.Helper()
	e.reset(t, "app.river_job, app.river_leader, app.river_queue")
	pool := warmedUnlockedWorkerPool(t, e.c)
	jobID := e.insertJob(t, startupJobArgs{}, testQueue, 1, "", "")
	refused := errors.New("transport unavailable")
	var ready func(context.Context) bool
	runner := jobs.Runner{BeforeIntake: func(ctx context.Context, signal func(context.Context) bool) error {
		ready = signal
		if signal(ctx) {
			t.Fatal("ready during preparation")
		}
		return refused
	}}
	if err := runner.Run(t.Context(), pool, newStartupRegistry()); !errors.Is(err, refused) || ready == nil || ready(t.Context()) {
		t.Fatalf("transport refusal = %v", err)
	}
	assertNoLeader(t, e.db)
	var untouched bool
	check(t, e.db.QueryRow(t.Context(), "SELECT state='available' AND attempt=0 FROM app.river_job WHERE id=$1", jobID).Scan(&untouched))
	if !untouched {
		t.Fatal("job was claimed before admission")
	}
	e.insertJob(t, orderDraftExpiryArgs{}, "other", 1, "", "")
	if err := runner.Run(t.Context(), pool, newStartupRegistry()); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("unknown kind = %v", err)
	}
	assertNoLeader(t, e.db)
	e.reset(t, "app.river_job")
	t.Run("start_deadline", func(t *testing.T) {
		release := lockTableExclusive(t, e.c, "app.river_queue")
		defer release()
		ctx := worker.WithStartupBudget(t.Context(), 250*time.Millisecond)
		var before func(context.Context) bool
		runner := jobs.Runner{BeforeIntake: func(_ context.Context, signal func(context.Context) bool) error {
			before = signal
			return nil
		}}
		err := runner.Run(ctx, pool, newStartupRegistry())
		if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil || before == nil || before(ctx) {
			t.Fatalf("blocked Start returned %v, parent = %v", err, ctx.Err())
		}
		assertNoLeader(t, e.db)
		awaitPoolIdle(t, pool)
	})
	t.Run("live", func(t *testing.T) { e.liveReadiness(t, pool) })
	t.Run("periodic", func(t *testing.T) {
		e.reset(t, "app.river_job")
		r := newStartupRegistry()
		jobs.RegisterPeriodic[startupJobArgs](r, testQueue, time.Hour)
		ready := startRunner(t, pool, jobs.Runner{}, r, false)
		e.checkEnqueue(t, ready, false)
	})
}

func startRunner(t *testing.T, pool *pgxpool.Pool, runner jobs.Runner, registry *jobs.Registry, waitStartupExpiry bool) func(context.Context) bool {
	t.Helper()
	budget := 2 * time.Second
	if waitStartupExpiry {
		budget = 300 * time.Millisecond
	}
	run, stop := context.WithCancel(worker.WithStartupBudget(t.Context(), budget))
	startup, cancelStartup := worker.StartupContext(run)
	defer cancelStartup()
	prepared := make(chan func(context.Context) bool, 1)
	runner.BeforeIntake = func(startup context.Context, ready func(context.Context) bool) error {
		if ready(startup) {
			return errors.New("ready before Start")
		}
		prepared <- ready
		return nil
	}
	var result error
	done := make(chan struct{})
	go func() {
		defer close(done)
		result = runner.Run(run, pool, registry)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		if result != nil {
			t.Error(result)
		}
	})
	select {
	case <-done:
		t.Fatalf("runner exited during startup: %v", result)
	case ready := <-prepared:
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, err := backoff.Retry(ctx, func() (bool, error) {
			if !ready(ctx) {
				return false, errors.New("empty queue not ready")
			}
			return true, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)))
		check(t, err)
		if waitStartupExpiry {
			<-startup.Done()
			if !ready(ctx) {
				t.Fatal("startup timeout stopped the running client")
			}
		}
		return ready
	}
	return nil
}

func (e *telemetryEnv) checkEnqueue(t *testing.T, ready func(context.Context) bool, want bool) {
	t.Helper()
	_, err := e.db.Exec(t.Context(), "REVOKE INSERT (args) ON app.river_job FROM orders_worker")
	check(t, err)
	got := ready(t.Context())
	_, err = e.db.Exec(t.Context(), "GRANT INSERT (args) ON app.river_job TO orders_worker")
	check(t, err)
	if got != want || !ready(t.Context()) {
		t.Fatalf("ready without enqueue = %v, want %v and subsequent recovery", got, want)
	}
}

func (e *telemetryEnv) liveReadiness(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	registry := jobs.NewRegistry()
	clients := make(chan *river.Client[pgx.Tx], 1)
	jobs.Register(registry, testQueue, 1, river.WorkFunc(func(ctx context.Context, job *river.Job[startupJobArgs]) error {
		client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
		if err == nil {
			clients <- client
		}
		return err
	}))
	var block atomic.Bool
	entered := make(chan struct{})
	runner := jobs.Runner{Ready: func(ctx context.Context) bool {
		if block.Load() {
			close(entered)
			<-ctx.Done()
		}
		return true
	}}
	ready := startRunner(t, pool, runner, registry, true)
	e.checkEnqueue(t, ready, true)
	unknown := e.insertJob(t, orderDraftExpiryArgs{}, "other", 1, "", "")
	if !ready(t.Context()) {
		t.Fatal("probe rechecked historical kinds")
	}
	_, err := e.db.Exec(t.Context(), "REVOKE DELETE ON app.river_queue FROM orders_worker")
	check(t, err)
	got := ready(t.Context())
	_, err = e.db.Exec(t.Context(), "GRANT DELETE ON app.river_queue TO orders_worker")
	check(t, err)
	if got || !ready(t.Context()) {
		t.Fatal("queue privileges did not change readiness")
	}
	var unchanged bool
	check(t, e.db.QueryRow(t.Context(), `SELECT attempt=0 AND state='available' AND NOT EXISTS (
		SELECT FROM app.river_queue WHERE paused_at IS NOT NULL) FROM app.river_job WHERE id=$1`, unknown).Scan(&unchanged))
	if !unchanged {
		t.Fatal("negative probe changed pending work or paused queue")
	}
	id := e.insertJob(t, startupJobArgs{}, testQueue, 1, "", "")
	pgtest.AwaitSQL(t, e.db, 10*time.Second, 10*time.Millisecond,
		"SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1", id)
	client := <-clients
	block.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan bool, 1)
	go func() { result <- ready(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("probe did not start")
	}
	check(t, client.Stop(ctx))
	if <-result || ctx.Err() != nil || ready(ctx) {
		t.Fatal("stopped client remained ready or did not cancel probe")
	}
	check(t, jobs.CheckBaseWorkerAccess(ctx, pool))
}
