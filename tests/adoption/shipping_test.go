//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestShippingAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{
		files: []string{"deploy/postgres.sql", "dev/migrations.sh"},
		src:   "testdata/shipping",
		dst:   "shipping",
		beforeRewrite: func(_, dir string) {
			run(t, dir, "bash", "dev/migrations.sh", "add", "shipping/migrations", "receipts", "exports")
		},
	})
	api := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./shipping"))
	adoptiontest.Paths(api).Reject(t, "example.org/acme/internal/platform/exports/exportworker", "example.org/acme/internal/platform/jobs", "example.org/acme/internal/platform/postgres/migrate")
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-tags=integration", "-deps", "-test", "./shipping"))
	adoptiontest.Paths(deps).Reject(t, "github.com/aws/aws-sdk-go-v2/", "github.com/nats-io/")
	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "shipping", "app,worker")
	out := filepath.Join(dir, "shipping")
	writeRoleConfigs(t, cluster, "shipping", out, "migrator", "app", "worker")
	write(t, filepath.Join(out, "admin.dsn"), []byte(cluster.AdminDSN("shipping")))
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./shipping"},
		adoptiontest.RequiredTest{Package: "example.org/acme/shipping", Test: "TestStatements"})
}
