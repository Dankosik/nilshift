//go:build integration

package tickettest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func StartWorker(t *testing.T, cfg postgres.Config) *probe.Process {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "tickets-worker")
	if output, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "example.com/backend/tests/integration/tickets/cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("build tickets worker: %v: %s", err, output)
	}
	data, err := yaml.Marshal(jobs.Config{Postgres: cfg})
	Check(t, err)
	file := filepath.Join(dir, "worker.yaml")
	Check(t, os.WriteFile(file, data, 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, "tickets", cfg)
	Check(t, err)
	defer pool.Close()
	conn, err := pool.Acquire(ctx)
	Check(t, err)
	defer conn.Release()
	var started time.Time
	Check(t, conn.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&started))
	p := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 15 * time.Second, Stderr: os.Stderr}, bin, "-f", file)
	pgtest.AwaitSQLWhileRunning(t, conn.Conn(), p, 10*time.Second, 20*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.river_queue WHERE name='ticket_exports' AND updated_at >= $1)`, started)
	return p
}
