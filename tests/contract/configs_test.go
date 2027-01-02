package contract_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"example.com/backend/examples/invitations/invitationshttp"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
)

func TestInvitationStartupChecksNestedProfilesBeforePool(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "invitations")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "./examples/invitations/cmd/api")
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build invitations: %v\n%s", err, out)
	}
	cfg, err := service.Load[invitationshttp.Config]("../../examples/invitations/cmd/api/invitations.yaml")
	if err != nil {
		t.Fatal(err)
	}
	reserved := listen(t)
	defer reserved.Close()
	cfg.ListenOn = reserved.Addr().String()
	cfg.Postgres.Database = marker
	check := func(want string) {
		t.Helper()
		file := filepath.Join(dir, marker+".yaml")
		data, err := yaml.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, data, 0o600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		run := exec.CommandContext(ctx, bin, "-f", file)
		run.Env = []string{}
		out, err := run.CombinedOutput()
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != 1 || string(out) != "invitations phase=startup outcome=failed cause=configuration_invalid component="+want+"\n" {
			t.Fatalf("startup with %s: %v, output %q", want, err, out)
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
		if _, err := service.Load[T](filepath.Join("..", "..", rel)); err != nil {
			t.Fatal(err)
		}
	})
}
