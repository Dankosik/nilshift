//go:build integration

package adoption_test

import (
	"path/filepath"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestLocalPostgresAdoption(t *testing.T) {
	dir := t.TempDir()
	for _, file := range []string{"go.mod", "go.sum", "deploy/postgres.sql", "dev/migrations.sh"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join("..", "..", file)))
	}
	adoptiontest.CopyTreeSkipTests(t, "../../internal/platform", filepath.Join(dir, "internal", "platform"), map[string]bool{"testdata": true})
	adoptiontest.CopyTreeSkip(t, "testdata/localpostgres", filepath.Join(dir, "studio"), nil)
	run(t, dir, "bash", "dev/migrations.sh", "add", "studio/cmd/mail/migrations", "receipts", "jobs-app")
	run(t, dir, "bash", "dev/migrations.sh", "add", "studio/cmd/mail/migrations", "mail-app")
	rewriteProduct(t, dir)
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./studio"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase/membership"},
		adoptiontest.RequiredTest{Package: "example.org/acme/studio", Test: "TestLocalDatabase/mail"})
}
