//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestShippingAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, rel := range []string{"internal/platform", "tests/fixtures/probe", "tests/fixtures/pgtest"} {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, rel), filepath.Join(dir, rel), map[string]bool{"testdata": true})
	}
	adoptiontest.CopyTreeSkip(t, "testdata/shipping", filepath.Join(dir, "shipping"), nil)
	for name, src := range map[string]string{
		"00001_receipt.sql": "idempotency/schema.sql",
		"00002_river.sql":   "jobs/migrate/schema.sql",
		"00003_enqueue.sql": "jobs/migrate/enqueue_app.sql",
		"00004_exports.sql": "exportjob/schema.sql",
	} {
		write(t, filepath.Join(dir, "shipping", "migrations", name), read(t, filepath.Join(root, "internal", "platform", src)))
	}
	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	api := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./shipping"))
	adoptiontest.Paths(api).Reject(t, "example.org/acme/internal/platform/exportworker", "example.org/acme/internal/platform/jobs", "example.org/acme/internal/platform/postgres/migrate")
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-tags=integration", "-deps", "-test", "./shipping"))
	adoptiontest.Paths(deps).Reject(t, "github.com/aws/aws-sdk-go-v2/", "github.com/nats-io/")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./shipping"},
		adoptiontest.RequiredTest{Package: "example.org/acme/shipping", Test: "TestStatements"})
}
