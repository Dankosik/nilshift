package contract_test

import (
	"path/filepath"
	"testing"

	mailworker "example.com/backend/examples/invitations/events/mail/worker"
	"example.com/backend/examples/invitations/rpc/mailserver"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/service"
)

func TestCheckedInExampleYAMLConfigsDecode(t *testing.T) {
	checkExampleConfig[service.LocalConfig](t, "examples/rpc/catalog/etc/catalog.yaml")
	checkExampleConfig[resendworker.Config](t, "examples/booking/jobs/cmd/worker/worker.yaml")
	checkExampleConfig[resendworker.Config](t, "examples/invitations/jobs/cmd/worker/worker.yaml")
	checkExampleConfig[relay.Config](t, "examples/invitations/events/cmd/worker/worker.yaml")
	checkExampleConfig[mailserver.Config](t, "examples/invitations/events/cmd/mail-source/source.yaml")
	checkExampleConfig[mailworker.Config](t, "examples/invitations/events/mail/cmd/worker/worker.yaml")
	checkExampleConfig[runner.Config](t, "examples/invitations/events/mail/cmd/subscriber/subscriber.yaml")
	checkExampleConfig[runner.Config](t, "examples/inventory/events/cmd/subscriber/subscriber.yaml")
	checkExampleConfig[relay.Config](t, "examples/payments/events/cmd/relay/relay.yaml")
	checkExampleConfig[jobs.Config](t, "examples/messaging/orders/etc/orders-jobs.yaml")
	checkExampleConfig[relay.Config](t, "examples/messaging/orders/etc/orders-worker.yaml")
	checkExampleConfig[runner.Config](t, "examples/messaging/audit/etc/audit.yaml")
}

func checkExampleConfig[T any](t *testing.T, rel string) {
	t.Helper()
	t.Run(rel, func(t *testing.T) {
		if _, err := service.Load[T](filepath.Join("..", "..", rel)); err != nil {
			t.Fatal(err)
		}
	})
}
