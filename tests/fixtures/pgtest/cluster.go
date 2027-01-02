//go:build integration

package pgtest

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/tests/fixtures/probe"
)

var repoRoot = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "go", "env", "GOMOD").Output()
	if err != nil {
		return "", err
	}
	dir := filepath.Dir(strings.TrimSpace(string(out)))
	if _, err := os.Stat(filepath.Join(dir, "deploy", "postgres.sql")); err != nil {
		if parent := filepath.Dir(dir); parent != dir {
			if _, err := os.Stat(filepath.Join(parent, "deploy", "postgres.sql")); err == nil {
				return parent, nil
			}
		}
	}
	return dir, nil
})

type Cluster struct {
	*postgrestest.Cluster
	root      string
	passwords map[string]string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func AwaitSQL(t *testing.T, db *pgx.Conn, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	AwaitSQLWhileRunning(t, db, nil, timeout, interval, query, args...)
}

func AwaitSQLWhileRunning(t *testing.T, db *pgx.Conn, proc *probe.Process, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(ctx, func() (bool, error) {
		if proc != nil {
			if code, exited := proc.ExitCode(); exited {
				return false, backoff.Permanent(fmt.Errorf("process %d exited early with code %d", proc.PID(), code))
			}
		}
		var ok bool
		if err := db.QueryRow(ctx, query, args...).Scan(&ok); err != nil {
			return false, backoff.Permanent(err)
		}
		if !ok {
			return false, pending
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %s: %v", query, err)
	}
}

func run(t *testing.T, dir string, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %s: %v", name, args[0], err)
	}
	return strings.TrimSpace(string(out))
}

func Start(t *testing.T) *Cluster {
	t.Helper()
	root, err := repoRoot()
	check(t, err)
	return StartFrom(t, root)
}

func StartFrom(t *testing.T, root string) *Cluster {
	t.Helper()
	passwords := make(map[string]string)
	return &Cluster{Cluster: postgrestest.StartCluster(t, root, passwords), root: root, passwords: passwords}
}

func (c *Cluster) Stop(t *testing.T) {
	t.Helper()
	check(t, probe.StopPostgres(c.Container))
}

func (c *Cluster) Gate(t *testing.T, login string) *postgrestest.Gate {
	t.Helper()
	return postgrestest.NewGate(t, c.Config(login))
}

func (c *Cluster) DSN(login string) string {
	return c.dsn(login, c.Config(login).Database)
}

func (c *Cluster) AdminDSN(owner string) string {
	return c.dsn("postgres", owner)
}

func (c *Cluster) dsn(login, owner string) string {
	u := url.URL{Scheme: "postgres", Host: c.Config(login).Address, Path: "/" + owner, User: url.UserPassword(login, c.passwords[login])}
	q := url.Values{"sslmode": {"verify-full"}, "sslrootcert": {c.Config(login).CAFile}, "sslcertmode": {"disable"}, "require_auth": {"scram-sha-256"}}
	u.RawQuery = q.Encode()
	return u.String()
}
