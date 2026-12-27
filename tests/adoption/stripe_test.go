//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestStripeRentalAdoption(t *testing.T) {
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, rel := range []string{"internal/platform", "tests/fixtures/probe", "tests/fixtures/pgtest"} {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, rel), filepath.Join(dir, rel), map[string]bool{"testdata": true})
	}
	adoptiontest.CopyTreeSkip(t, "testdata/striperental", filepath.Join(dir, "rental"), nil)
	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./internal/platform/stripepay/receiver"))
	adoptiontest.Paths(deps).Reject(t, "github.com/nats-io/", "example.org/acme/internal/platform/stripeclient", "example.org/acme/internal/platform/paymentworker", "example.org/acme/internal/platform/paymentschema")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "-tags=integration", "./rental"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rental", Test: "TestRental/before_network"},
		adoptiontest.RequiredTest{Package: "example.org/acme/rental", Test: "TestRental/lost_reply"})
}
