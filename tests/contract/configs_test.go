package contract_test

import (
	"path/filepath"
	"testing"

	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/resendremote"
	"example.com/backend/internal/platform/service"
)

func TestCheckedInExampleYAMLConfigsDecode(t *testing.T) {
	checkExampleConfig[service.LocalConfig](t, "tests/contract/rpc/catalog/etc/catalog.yaml")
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
}

func checkExampleConfig[T any](t *testing.T, rel string) {
	t.Helper()
	t.Run(rel, func(t *testing.T) {
		if _, err := service.Load[T](filepath.Join("..", "..", rel)); err != nil {
			t.Fatal(err)
		}
	})
}
