package postgrestest

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
)

const (
	// PostgresImage is the pinned PostgreSQL container image used by local test clusters.
	PostgresImage = "postgres:18.7-bookworm@sha256:d010eedf02d9fddccef1645e12d6ea4154b2b412606e130bc2149740613fcbc0"
	// HostAuthentication is the pg_hba.conf policy enforcing TLS and SCRAM-SHA-256 on TCP connections.
	HostAuthentication = "local all postgres trust\nhostssl all all 127.0.0.0/8 scram-sha-256\n"
	// PostgresStartup is the container entrypoint command enabling TLS and terse error logging.
	PostgresStartup = `cp /server/server.key /tmp/key
chmod 0600 /tmp/key
exec docker-entrypoint.sh postgres -c listen_addresses=127.0.0.1,127.0.0.2 -c hba_file=/server/pg_hba.conf -c ssl=on -c ssl_cert_file=/server/server.crt -c ssl_key_file=/tmp/key -c shared_preload_libraries=pg_stat_statements -c log_min_error_statement=panic -c log_error_verbosity=terse`
)

func docker(ctx context.Context, args ...string) *exec.Cmd {
	return exec.CommandContext(ctx, "docker", args...) //nolint:gosec // G204: local fixture commands pass arguments directly to Docker.
}

func run(t *testing.T, cmd *exec.Cmd) string {
	t.Helper()
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %s: %v", cmd.Args[0], cmd.Args[1], err)
	}
	return strings.TrimSpace(string(out))
}

func startServer(t *testing.T, password []byte) (id, address, caFile string) {
	t.Helper()
	if !strings.HasPrefix(run(t, docker(t.Context(), "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}")), "unix://") {
		t.Fatal("local PostgreSQL requires a local Docker socket")
	}

	server := filepath.Join(t.TempDir(), "server")
	check(t, os.Mkdir(server, 0o700))
	check(t, os.Chmod(server, 0o711)) //nolint:gosec // G302: container uid 999 needs traversal under any host umask.
	write := func(name string, data []byte) {
		t.Helper()
		path := filepath.Join(server, name)
		check(t, os.WriteFile(path, data, 0o600))
		check(t, os.Chmod(path, 0o444)) //nolint:gosec // G302: read-only bind for uid 999 inside a private test directory.
	}
	caFile, ca, key := writeLoopbackCA(t, t.TempDir(), "ca.crt", "postgres.test")
	der, err := x509.MarshalPKCS8PrivateKey(key)
	check(t, err)
	write("server.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	write("server.crt", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}))
	write("password", password)
	write("pg_hba.conf", []byte(strings.Replace(HostAuthentication, "127.0.0.0/8", "0.0.0.0/0", 1)))
	startup := strings.Replace(PostgresStartup, "127.0.0.1,127.0.0.2", "0.0.0.0", 1)
	id = run(t, docker(t.Context(), "create", "--publish", "127.0.0.1::5432", "--user", "999:999",
		"--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only",
		"--tmpfs", "/tmp:rw,noexec,nosuid,mode=1777", "--tmpfs", "/var/run/postgresql:rw,noexec,nosuid,uid=999,gid=999,mode=0700",
		"--mount", "type=bind,src="+server+",dst=/server,readonly", "-e", "POSTGRES_PASSWORD_FILE=/server/password",
		"--entrypoint", "bash", PostgresImage, "-euc", startup))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Minute)
		defer cancel()
		if err := docker(ctx, "rm", "-fv", id).Run(); err != nil {
			t.Errorf("remove local database: %v", err)
		}
	})
	run(t, docker(t.Context(), "start", id))
	address = run(t, docker(t.Context(), "port", id, "5432/tcp"))
	addr, err := netip.ParseAddrPort(address)
	if err != nil || !addr.Addr().IsLoopback() {
		t.Fatal("expected a single loopback PostgreSQL port")
	}
	WaitPostgres(t, id)

	return id, address, caFile
}

// PSQL executes sql inside container id as superuser postgres against database
// and returns trimmed output, failing t on error.
func PSQL(t *testing.T, id, database, sql string, opts ...string) string {
	t.Helper()
	args := []string{"exec", "-i", id, "psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", database}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := docker(ctx, append(args, opts...)...)
	cmd.Stdin = strings.NewReader(sql + "\n")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("operator step failed in %s: %v", database, err)
	}
	return strings.TrimSpace(string(out))
}

// WaitPostgres waits until container id accepts PostgreSQL 18.7 connections
// with hostssl + scram-sha-256 rules active, failing t on timeout or mismatch.
func WaitPostgres(t *testing.T, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	pending := errors.New("postgres not ready")
	_, err := backoff.Retry(ctx, func() (struct{}, error) {
		if docker(ctx, "exec", id, "pg_isready", "-U", "postgres", "-h", "127.0.0.1", "-q").Run() == nil {
			return struct{}{}, nil
		}
		state, err := docker(ctx, "inspect", "--format", "{{.State.Running}}", id).Output()
		if err != nil || strings.TrimSpace(string(state)) != "true" {
			return struct{}{}, backoff.Permanent(errors.New("PostgreSQL did not accept TCP connections"))
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(100*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("PostgreSQL did not accept TCP connections")
	}
	if PSQL(t, id, "postgres", "SHOW server_version_num;") != "180007" {
		t.Fatal("expected PostgreSQL 18.7")
	}
	if PSQL(t, id, "postgres", "SELECT count(*)=1 AND bool_and(type='hostssl' AND auth_method='scram-sha-256') FROM pg_hba_file_rules WHERE type LIKE 'host%';") != "t" {
		t.Fatal("expected verified password authentication over TLS")
	}
}
