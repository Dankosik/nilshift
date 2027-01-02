package contract_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/invitations/invitationshttp"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/web/pgapi"
)

func TestInvitationStartupChecksNestedProfilesBeforePool(t *testing.T) {
	t.Parallel()
	cfg, err := service.Load[invitationshttp.Config]("../../examples/invitations/cmd/api/invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	reserved := listen(t)
	defer reserved.Close()
	cfg.ListenOn = reserved.Addr().String()
	cfg.Postgres.Database = marker
	opts := bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Writes: []postgres.WriteBudget{postgres.DefaultWriteBudget()},
	}
	check := func(want string) {
		t.Helper()
		err := bearerapi.Run(t.Context(), opts, cfg, invitationshttp.Mount)
		got := proc.FormatFailure(err, pgapi.Failure)
		if err == nil || got != "phase=startup outcome=failed cause=configuration_invalid component="+want {
			t.Fatalf("startup with %s: err=%v, formatted=%q", want, err, got)
		}
	}
	limit, audience := cfg.MaxConcurrent, cfg.Identity.Audience
	cfg.MaxConcurrent, cfg.Identity.Audience = 0, " "+marker
	check("server field=MaxConcurrent reason=out_of_range")
	cfg.MaxConcurrent = limit
	check("identity field=Audience reason=invalid")
	cfg.Identity.Audience = audience
	check("postgres field=Database reason=conflict")
}

func TestCheckedInExampleYAMLConfigsDecode(t *testing.T) {
	t.Parallel()
	checkExampleConfig[resendworker.Config](t, "tests/integration/booking/jobs/cmd/worker/worker.yaml")
	checkExampleConfig[resendworker.Config](t, "tests/integration/invitations/jobs/cmd/worker/worker.yaml")
	checkExampleConfig[relay.Config](t, "tests/integration/invitations/events/cmd/worker/worker.yaml")
	checkExampleConfig[pgpeer.Config](t, "tests/integration/invitations/events/cmd/mail-source/source.yaml")
	checkExampleConfig[resendremote.Config](t, "tests/integration/invitations/events/mail/cmd/worker/worker.yaml")
	checkExampleConfig[runner.Config](t, "tests/integration/invitations/events/mail/cmd/subscriber/subscriber.yaml")
	checkExampleConfig[runner.Config](t, "tests/integration/inventory/events/cmd/subscriber/subscriber.yaml")
	checkExampleConfig[payworker.WorkerConfig](t, "tests/integration/payments/cmd/worker/worker.yaml")
	checkExampleConfig[payworker.WorkerConfig](t, "tests/integration/payments/events/cmd/worker/worker.yaml")
	checkExampleConfig[relay.Config](t, "tests/integration/payments/events/cmd/relay/relay.yaml")
	checkExampleConfig[jobs.Config](t, "tests/messaging/orders/etc/orders-jobs.yaml")
	checkExampleConfig[relay.Config](t, "tests/messaging/orders/etc/orders-worker.yaml")
	checkExampleConfig[runner.Config](t, "examples/audit/etc/audit.yaml")
	checkExampleConfig[service.LocalConfig](t, "tests/contract/rpc/rates/etc/rates.yaml")
}

func checkExampleConfig[T any](t *testing.T, rel string) {
	t.Helper()
	t.Run(rel, func(t *testing.T) {
		t.Parallel()
		if _, err := service.Load[T](filepath.Join("..", "..", rel)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestEntrypointEnvScriptContract(t *testing.T) {
	t.Parallel()
	pkiDir := peertest.WriteStandardPKI(t, time.Now())
	readPEM := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(pkiDir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "deploy", "entrypoint-env.sh"))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	cfgPathFile := filepath.Join(tmp, "cfg-path.txt")
	envDumpFile := filepath.Join(tmp, "env-dump.txt")
	stubBin := filepath.Join(tmp, "stub-app.sh")
	stub := "#!/usr/bin/env bash\nset -euo pipefail\nprintf '%s\\n' \"$2\" >\"$CAPTURE_CFG\"\nenv >\"$CAPTURE_ENV\"\n"
	if err := os.WriteFile(stubBin, []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	workTmp := filepath.Join(tmp, "dir with spaces #1")
	if err := os.MkdirAll(workTmp, 0o700); err != nil {
		t.Fatal(err)
	}
	baseEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"TMPDIR=" + workTmp,
		"CAPTURE_CFG=" + cfgPathFile,
		"CAPTURE_ENV=" + envDumpFile,
		"APP_BIN=" + stubBin,
		"APP_LISTEN_ON=[::]:8443",
		"APP_TLS_CERT_PEM=" + readPEM("server.pem"),
		"APP_TLS_KEY_PEM=" + readPEM("server.key"),
		"APP_PG_ADDRESS=[::1]:5432",
		"APP_PG_DATABASE=orders",
		"APP_PG_USER=orders_app",
		"APP_PG_PASSWORD=secret-pass\n",
		"APP_PG_CA_PEM=" + readPEM("ca.pem"),
		"PGHOST=ambient.invalid",
		"PGPASSWORD=leaked-pg",
		"OTEL_EXPORTER_OTLP_ENDPOINT=https://ambient.invalid",
	}

	cmd := exec.CommandContext(t.Context(), "bash", script)
	cmd.Env = baseEnv
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("entrypoint-env.sh failed: %v\n%s", err, out)
	}
	cfgPathBytes, err := os.ReadFile(cfgPathFile)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := strings.TrimSpace(string(cfgPathBytes))
	if info, err := os.Stat(filepath.Dir(cfgPath)); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("runtime dir mode = %o (%v), want 0700", info.Mode().Perm(), err)
	}
	cfg, err := service.Load[pgapi.Config](cfgPath)
	if err != nil {
		t.Fatalf("service.Load rendered config: %v", err)
	}
	for _, secretPath := range []string{cfgPath, cfg.TLS.KeyFile, cfg.Postgres.PasswordFile} {
		if info, err := os.Stat(secretPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("%s mode = %o (%v), want 0600", secretPath, info.Mode().Perm(), err)
		}
	}
	if cfg.ListenOn != "[::]:8443" || cfg.Postgres.Address != "[::1]:5432" || cfg.Postgres.Database != "orders" || cfg.Postgres.User != "orders_app" {
		t.Fatalf("decoded config = %+v", cfg)
	}
	if err := web.ValidateHTTPS(cfg.Server); err != nil {
		t.Fatalf("web.ValidateHTTPS: %v", err)
	}
	if _, err := web.PrepareTLS(cfg.TLS); err != nil {
		t.Fatalf("web.PrepareTLS: %v", err)
	}
	prepCtx, cancelPrep := context.WithTimeout(t.Context(), 5*time.Second)
	_, prepErr := postgres.PreparePool(prepCtx, "orders", cfg.Postgres)
	cancelPrep()
	if prepErr != nil {
		t.Fatalf("postgres.PreparePool: %v", prepErr)
	}

	envDump, err := os.ReadFile(envDumpFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"PGHOST=", "PGPASSWORD=", "OTEL_EXPORTER_OTLP_ENDPOINT=", "APP_TLS_CERT_PEM=", "APP_TLS_KEY_PEM=", "APP_PG_PASSWORD=", "APP_PG_CA_PEM="} {
		if strings.Contains(string(envDump), forbidden) {
			t.Fatalf("child environment leaked %s", forbidden)
		}
	}

	for _, tc := range []struct {
		name     string
		override string
		wantErr  string
	}{
		{"newline_injection", "APP_PG_USER=app_user\nMaxConns: 99", "APP_PG_USER must not contain line breaks"},
		{"non_integer_timeout", "APP_TIMEOUT_MILLIS=2000;evil", "APP_TIMEOUT_MILLIS must be a non-negative integer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			bad := exec.CommandContext(t.Context(), "bash", script)
			bad.Env = append(append([]string(nil), baseEnv...), tc.override)
			out, err := bad.CombinedOutput()
			if err == nil || !strings.Contains(string(out), tc.wantErr) {
				t.Fatalf("expected failure %q for %s, got err=%v:\n%s", tc.wantErr, tc.name, err, out)
			}
		})
	}
}
