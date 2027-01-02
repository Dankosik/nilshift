//go:build integration

package jobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

func closeConn(t *testing.T, conn *pgx.Conn) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(ctx)
	})
}

func TestJobs(t *testing.T) {
	c := pgtest.Start(t)
	orders := c.Provision(t, ordersRoot)
	t.Run("producer_readiness", func(t *testing.T) { testProducerWriteReadiness(t, c, orders.App) })
	t.Run("startup_and_telemetry", func(t *testing.T) { testRiverStartupInterruptionAndCleanup(t, c, orders.App) })
	t.Run("worker_compatibility", func(t *testing.T) { testWorkerCompatibility(t, c) })
	t.Run("export_and_mail", func(t *testing.T) { testExportAndMail(t, c) })
	t.Run("worker_restart", func(t *testing.T) { testWorkerRestart(t, c) })
	t.Run("concurrent_local_runs", func(t *testing.T) { testConcurrentLocalRuns(t, c) })
	t.Run("local_commit_confirmation", func(t *testing.T) { testLocalCommitConfirmation(t, c) })
	t.Run("warehouse_leader", func(t *testing.T) { testWarehouseLeaderScheduleAndStartup(t, c) })
}
