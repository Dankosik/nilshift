package worker_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/worker"
)

func TestReadinessStopsAndJoinsProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		signal := worker.NewReadiness(ctx)
		if signal.Ready(ctx) {
			t.Fatal("ready before admission")
		}
		var block bool
		release := make(chan struct{})
		signal.Start(func(probe context.Context) bool {
			if block {
				<-probe.Done()
				<-release
			}
			return true
		})
		if !signal.Ready(ctx) {
			t.Fatal("not ready after admission")
		}
		block = true
		results := make(chan bool, 4)
		for range cap(results) {
			go func() { results <- signal.Ready(t.Context()) }()
		}
		synctest.Wait()
		cancel()
		if signal.Ready(t.Context()) {
			t.Fatal("ready during drain")
		}
		done := signal.Close()
		select {
		case <-done:
			t.Fatal("returned before active probes")
		default:
		}
		close(release)
		<-done
		for range cap(results) {
			if <-results {
				t.Fatal("late success during drain")
			}
		}
	})
}

func TestZeroReadinessFailsClosedWithoutBlocking(t *testing.T) {
	var r worker.Readiness
	if r.Ready(t.Context()) {
		t.Fatal("zero Readiness reported ready")
	}
	r.Start(func(context.Context) bool { return true })
	if r.Ready(t.Context()) {
		t.Fatal("zero Readiness accepted Start")
	}
	select {
	case <-r.Close():
	default:
		t.Fatal("zero Readiness Close blocked instead of returning a closed channel")
	}

	probeCtx, cancelProbe := context.WithCancel(t.Context())
	active := worker.NewReadiness(t.Context())
	defer active.Close()
	active.Start(func(context.Context) bool {
		cancelProbe()
		return true
	})
	if active.Ready(probeCtx) {
		t.Fatal("ready despite probe context cancellation during check")
	}

	parentCtx, cancelParent := context.WithCancel(t.Context())
	parentGate := worker.NewReadiness(parentCtx)
	defer parentGate.Close()
	parentGate.Start(func(context.Context) bool {
		cancelParent()
		return true
	})
	if parentGate.Ready(t.Context()) {
		t.Fatal("ready despite parent context cancellation during check")
	}
}

func TestWorkerSharesStartupBudget(t *testing.T) {
	isolateTelemetry(t)
	fix := postgrestest.WriteFixture(t, "worker-pass-canary\n")
	var first time.Time
	opts := worker.Options{
		Owner: "orders", ServiceName: "orders-worker",
		Postgres:       fix.Config("orders", "orders_worker"),
		StartupTimeout: time.Second,
		CheckAccess: func(ctx context.Context, _ *pgxpool.Pool) error {
			first, _ = ctx.Deadline()
			return nil
		},
	}
	err := worker.Run(t.Context(), opts, func(ctx context.Context, _ *pgxpool.Pool) error {
		startup, cancel := worker.StartupContext(ctx)
		defer cancel()
		if next, ok := startup.Deadline(); !ok || !next.Equal(first) {
			return errors.New("startup budget reset")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestStartupBudgetDoesNotLimitProcessOrRenew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := worker.WithStartupBudget(t.Context(), time.Second)
		first, cancel := worker.StartupContext(run)
		defer cancel()
		<-first.Done()
		next, stop := worker.StartupContext(worker.WithStartupBudget(run, time.Minute))
		defer stop()
		if !errors.Is(next.Err(), context.DeadlineExceeded) || run.Err() != nil {
			t.Fatalf("startup = %v, process = %v", next.Err(), run.Err())
		}
	})
}
