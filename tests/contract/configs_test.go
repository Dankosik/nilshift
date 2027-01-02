package contract_test

import (
	"path/filepath"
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
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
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
