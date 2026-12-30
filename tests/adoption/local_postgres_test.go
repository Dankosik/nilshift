//go:build integration

package adoption_test

import (
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestLocalPostgresAdoption(t *testing.T) {
	_, dir := prepareProduct(t, productSpec{
		files: []string{"deploy/postgres.sql", "dev/migrations.sh"},
		src:   "testdata/localpostgres",
		dst:   "studio",
		beforeRewrite: func(_, dir string) {
			run(t, dir, "bash", "dev/migrations.sh", "add", "studio/cmd/mail/migrations", "receipts", "jobs-app")
			run(t, dir, "bash", "dev/migrations.sh", "add", "studio/cmd/mail/migrations", "mail-app")
		},
	})
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./studio"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase/membership"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase/mail"})
}
