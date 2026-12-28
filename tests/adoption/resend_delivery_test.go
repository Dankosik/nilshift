//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestResendDeliveryAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	platform := filepath.Join(root, "internal", "platform")
	adoptiontest.CopyTreeSkipTests(t, platform, filepath.Join(dir, "internal", "platform"), map[string]bool{"testdata": true})
	adoptiontest.CopyTreeSkip(t, "testdata/resenddelivery", filepath.Join(dir, "rentals"), nil)
	for snapshot, source := range map[string]string{
		"queue/00001_river.sql":      "jobs/migrate/schema.sql",
		"queue/00002_producer.sql":   "jobs/migrate/enqueue_app.sql",
		"mail/00003_mail.sql":        "mail/enqueue/schema.sql",
		"mail/00004_sender.sql":      "mail/enqueue/enqueue_app.sql",
		"mail/00005_status.sql":      "mail/state/acceptance.sql",
		"tracked/00006_tracking.sql": "resenddelivery/schema/schema.sql",
		"tracked/00007_webhooks.sql": "webhook/ingest/schema.sql",
		"tracked/00008_recovery.sql": "webhook/ingest/redrive.sql",
		"tracked/00009_status.sql":   "resenddelivery/schema/status.sql",
	} {
		write(t, filepath.Join(dir, "rentals", snapshot), read(t, filepath.Join(platform, source)))
	}
	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./rentals"))
	adoptiontest.Paths(deps).Reject(t, "github.com/nats-io/", "github.com/stripe/", "github.com/pressly/goose/")
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "rentals", "app,worker")
	for _, role := range []string{"migrator", "app", "worker"} {
		cfg, err := json.Marshal(cluster.Config("rentals_" + role))
		check(t, err)
		write(t, filepath.Join(dir, "rentals", role+".json"), cfg)
	}
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./rentals"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rentals", Test: "TestRentalReady"})
}
