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
	_, dir := prepareProduct(t, productSpec{
		src: "testdata/timetable",
		dst: "timetable",
		afterRewrite: func(_, dir string) {
			regenerateProto(t, filepath.Join(dir, "timetable"), "api", "gen")
		},
	})
	deps := strings.Fields(run(t, dir, "go", "list", "-mod=readonly", "-deps", "./timetable"))
	adoptiontest.Paths(deps).Reject(t, "github.com/jackc/pgx/", "github.com/redis/", "github.com/nats-io/", "github.com/riverqueue/")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./timetable"},
		adoptiontest.RequiredTest{Package: "example.org/acme/timetable", Test: "TestTimetable/without_forecast"},
		adoptiontest.RequiredTest{Package: "example.org/acme/timetable", Test: "TestTimetable/forecast_lost"},
	)
}
