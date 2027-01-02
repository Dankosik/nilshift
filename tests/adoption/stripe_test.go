//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestStripeRentalAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{
		files: []string{"deploy/postgres.sql"},
		src:   "testdata/striperental",
		dst:   "rental",
	})
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./internal/platform/payments/stripe/receiver"))
	adoptiontest.Paths(deps).Reject(t, "github.com/nats-io/", "example.org/acme/internal/platform/payments/stripe/stripeclient", "example.org/acme/internal/platform/payments/payworker", "example.org/acme/internal/platform/payments/paymentschema")
	for _, mode := range []string{"local", "events"} {
		cluster := pgtest.StartFrom(t, dir)
		cluster.Prepare(t, "paystripe", "app,worker,webhook")
		out := filepath.Join(dir, "rental", mode)
		writeRoleConfigs(t, cluster, "paystripe", out, "migrator", "app", "worker", "webhook")
		write(t, filepath.Join(out, "admin.dsn"), []byte(cluster.AdminDSN("paystripe")))
	}
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./rental"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rental", Test: "TestRental/before_network"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rental", Test: "TestRental/lost_reply"})
}
