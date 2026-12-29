//go:build integration

package tickettest

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

var (
	buildMu  sync.Mutex
	buildDir string
	built    = map[string]string{}
)

func buildBinary(pkg string) (string, error) {
	buildMu.Lock()
	defer buildMu.Unlock()
	if bin, ok := built[pkg]; ok {
		return bin, nil
	}
	if buildDir == "" {
		dir, err := os.MkdirTemp("", "tickettest-bin-*")
		if err != nil {
			return "", err
		}
		buildDir = dir
	}
	bin := filepath.Join(buildDir, filepath.Base(pkg))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if output, err := exec.CommandContext(ctx, "go", "build", "-o", bin, pkg).CombinedOutput(); err != nil {
		return "", &buildError{pkg: pkg, err: err, output: string(output)}
	}
	built[pkg] = bin
	return bin, nil
}

type buildError struct {
	pkg    string
	err    error
	output string
}

func (e *buildError) Error() string {
	return "build " + e.pkg + ": " + e.err.Error() + ": " + e.output
}

func Build(t *testing.T, pkg string) string {
	t.Helper()
	bin, err := buildBinary(pkg)
	Check(t, err)
	return bin
}

func Cleanup() {
	buildMu.Lock()
	dir := buildDir
	buildDir = ""
	clear(built)
	buildMu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

func StartWorker(t *testing.T, cfg postgres.Config) *probe.Process {
	t.Helper()
	bin := Build(t, "example.com/backend/tests/integration/tickets/cmd/worker")
	dir := t.TempDir()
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
