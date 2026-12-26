//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestWebhookAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, rel := range []string{"internal/platform", "tests/fixtures/probe", "tests/fixtures/pgtest"} {
		adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, rel), filepath.Join(dir, rel), map[string]bool{"testdata": true})
	}
	adoptiontest.CopyTreeSkip(t, "testdata/webhook", filepath.Join(dir, "sync"), nil)
	const async = "tests/integration/webhook"
	adoptiontest.CopyTreeSkip(t, filepath.Join(root, async), filepath.Join(dir, async), nil)
	rewriteProduct(t, dir)
	run(t, dir, "go", "mod", "tidy")
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-tags=integration", "-deps", "-test", "./sync"))
	adoptiontest.Paths(deps).Reject(t, "github.com/riverqueue/", "github.com/stripe/", "github.com/nats-io/")
	adoptiontest.RunGoTest(t, dir, []string{
		"-mod=readonly", "-race", "-p=1", "-count=1", "-tags=integration",
		"-run=^(TestLocalEffect|TestWebhook)$/^attempts$/^applied_first$", "./sync", "./" + async,
	},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + async, Test: "TestWebhook/attempts/applied_first"},
		adoptiontest.RequiredTest{Package: "example.org/acme/sync", Test: "TestLocalEffect"})
}
