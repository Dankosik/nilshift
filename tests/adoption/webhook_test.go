//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestWebhookAdoption(t *testing.T) {
	t.Parallel()
	_, dir := prepareProduct(t, productSpec{
		files: []string{"deploy/postgres.sql"},
		src:   "testdata/webhook",
		dst:   "sync",
	})
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-tags=integration", "-deps", "-test", "./sync"))
	adoptiontest.Paths(deps).Reject(t, "github.com/riverqueue/", "github.com/stripe/", "github.com/nats-io/")
	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "counter", "app")
	writeRoleConfigs(t, cluster, "counter", filepath.Join(dir, "sync"), "migrator", "app")
	adoptiontest.RunGoTest(t, dir, []string{
		"-mod=readonly", "-race", "-count=1", "-tags=integration", "./sync",
	}, adoptiontest.RequiredTest{Package: "example.org/acme/sync", Test: "TestLocalEffect"})
}
