package jobs

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/worker"
)

type blockedAcquire struct {
	cancel  context.CancelFunc
	release chan struct{}
}

func (b blockedAcquire) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	b.cancel()
	<-b.release
	return ctx
}

func (blockedAcquire) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {}

func (blockedAcquire) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (blockedAcquire) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type startupProbe struct{}

func (startupProbe) Kind() string { return "startup_probe" }

func TestBlockedRiverStartupRetainsBothCauses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Registry)
		want      time.Duration
	}{
		{"ordinary", func(*Registry) {}, 3 * time.Second},
		{"attempt_guard", func(r *Registry) { r.RequireAttemptGuard() }, 3 * time.Second},
		{"local_completion", func(r *Registry) { r.RequireLocalCompletion() }, 13 * time.Second},
		{"full_attempt", func(r *Registry) { r.RequireDrainReserve(time.Second) }, 13 * time.Second},
		{"long_confirmation", func(r *Registry) { r.RequireDrainReserve(3 * time.Second) }, 14 * time.Second},
		{"process_override", func(r *Registry) {
			r.SetStopBudget(time.Second, 4*time.Second)
			r.RequireDrainReserve(time.Second)
		}, 4 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := NewRegistry()
				tc.configure(r)
				start := time.Now()
				blockRiverStartup(t, r)
				if got := time.Since(start); got != tc.want {
					t.Fatalf("drain took %v, want %v", got, tc.want)
				}
			})
		})
	}
}

func blockRiverStartup(t *testing.T, r *Registry) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/orders")
	if err != nil {
		t.Fatal(err)
	}
	startup, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	cfg.ConnConfig.Tracer = blockedAcquire{cancel: cancel, release: release}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	defer close(release)
	Register(r, "default", 1, river.WorkFunc(func(context.Context, *river.Job[startupProbe]) error { return nil }))
	process, err := r.newProcess(startup, pool)
	if err != nil {
		t.Fatal(err)
	}
	signal := worker.NewReadiness(t.Context())
	started := func() { t.Fatal("admitted before startup completed") }
	err = process.serve(t.Context(), startup, started, signal, nil)
	var output bytes.Buffer
	worker.ReportFailure(&output, "orders", err, StartupReason)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrDrainTimeout) || !errors.Is(err, proc.ErrDrain) ||
		output.String() != "orders failed startup_canceled cleanup=job_drain_timeout\n" {
		t.Fatalf("error %v, report %q", err, output.String())
	}
}
