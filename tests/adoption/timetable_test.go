//go:build integration

package adoption_test

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/tests/fixtures/adoptiontest"
)

func TestTimetableAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	adoptiontest.CopyTreeSkipTests(t, filepath.Join(root, "internal", "platform"), filepath.Join(dir, "internal", "platform"), nil)
	product := filepath.Join(dir, "timetable")
	adoptiontest.CopyTreeSkip(t, "testdata/timetable", product, nil)
	rewriteProduct(t, dir)
	regenerateProto(t, product, "api", "gen")
	assertNoTemplateReferences(t, dir)
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./timetable"))
	adoptiontest.Paths(deps).Reject(t, "github.com/jackc/pgx/", "github.com/redis/", "github.com/nats-io/", "github.com/riverqueue/")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./timetable"},
		adoptiontest.RequiredTest{Package: "example.org/acme/timetable", Test: "TestTimetable/without_forecast"},
		adoptiontest.RequiredTest{Package: "example.org/acme/timetable", Test: "TestTimetable/forecast_lost"},
	)
}
