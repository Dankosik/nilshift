//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestResendDeliveryAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{
		src: "testdata/resenddelivery",
		dst: "rentals",
		beforeRewrite: func(root, dir string) {
			platform := filepath.Join(root, "internal", "platform")
			for snapshot, source := range map[string]string{
				"queue/00001_river.sql":      "jobs/jobsmigrate/schema.sql",
				"queue/00002_producer.sql":   "jobs/jobsmigrate/enqueue_app.sql",
				"mail/00003_mail.sql":        "mail/mailenqueue/schema.sql",
				"mail/00004_sender.sql":      "mail/mailenqueue/enqueue_app.sql",
				"mail/00005_status.sql":      "mail/mailstate/acceptance.sql",
				"tracked/00006_tracking.sql": "mail/resenddelivery/schema/schema.sql",
				"tracked/00007_webhooks.sql": "webhook/ingest/schema.sql",
				"tracked/00008_recovery.sql": "webhook/ingest/redrive.sql",
				"tracked/00009_status.sql":   "mail/resenddelivery/schema/status.sql",
			} {
				write(t, filepath.Join(dir, "rentals", snapshot), read(t, filepath.Join(platform, source)))
			}
		},
	})
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./rentals"))
	adoptiontest.Paths(deps).Reject(t, "github.com/nats-io/", "github.com/stripe/", "github.com/pressly/goose/")
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "rentals", "app,worker")
	writeRoleConfigs(t, cluster, "rentals", filepath.Join(dir, "rentals"), "migrator", "app", "worker")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./rentals"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rentals", Test: "TestRentalReady"})
}
