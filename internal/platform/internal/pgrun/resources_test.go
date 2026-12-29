package pgrun_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/internal/pgrun"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestReleaseAfterDrain(t *testing.T) {
	oteltest.IsolateGlobals(t)
	reader := oteltest.RecordMetrics(t)
	fix := postgrestest.WriteFixture(t, "db-password")
	startup, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	pool, err := postgres.NewPool(startup, "orders", fix.Config("orders", "orders_app"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	start, err := telemetry.Prepare("orders-api", telemetry.Config{})
	if err != nil {
		t.Fatal(err)
	}
	var r pgrun.Resources
	if err := r.Start(startup, pool, "app", start); err != nil {
		t.Fatal(err)
	}
	observed := func() bool {
		_, ok := oteltest.CollectMetrics(t, reader)["db_pool_connections"]
		return ok
	}
	if result := r.Close(startup, proc.ErrDrain); !errors.Is(result.Err, proc.ErrDrain) || !observed() || postgrestest.IsClosedPool(t.Context(), pool) {
		t.Fatalf("released dependencies during drain: %+v", result)
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	if result := r.Close(expired, proc.ErrCleanup); !errors.Is(result.Err, proc.ErrCleanupTimeout) || !errors.Is(result.Err, proc.ErrCleanup) || result.TelemetryFailed || observed() {
		t.Fatalf("exhausted cleanup: %+v", result)
	}
}
