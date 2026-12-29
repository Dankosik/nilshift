package privileges_test

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/privileges"
)

var singleQuoted = regexp.MustCompile(`'([a-z_]+)'`)

func extractColumns(t *testing.T, sql, startMarker, endMarker string) []string {
	t.Helper()
	_, after, ok := strings.Cut(sql, startMarker)
	if !ok {
		t.Fatalf("missing %q", startMarker)
	}
	section, _, ok := strings.Cut(after, endMarker)
	if !ok {
		t.Fatalf("missing %q after %q", endMarker, startMarker)
	}
	matches := singleQuoted.FindAllStringSubmatch(section, -1)
	cols := make([]string, 0, len(matches))
	for _, m := range matches {
		cols = append(cols, m[1])
	}
	slices.Sort(cols)
	return cols
}

func TestVerifyRolesSQLMatchesEnqueueInsertColumns(t *testing.T) {
	enqueueCols := extractColumns(t, enqueue.InsertAccess, "ARRAY[", "]")
	verifyCols := extractColumns(t, privileges.VerifyRolesSQL, "enqueue AND attname IN (", ")")
	if len(enqueueCols) == 0 || !slices.Equal(enqueueCols, verifyCols) {
		t.Fatalf("river_job INSERT columns drifted: enqueue=%v verify=%v", enqueueCols, verifyCols)
	}
	insertSQL, verifySQL := enqueue.InsertAccess, privileges.VerifyRolesSQL
	for _, object := range []string{"app.river_job_id_seq", "app.river_job_state_in_bitmask"} {
		if !strings.Contains(insertSQL, object) || !strings.Contains(verifySQL, object) {
			t.Errorf("required enqueue object %q missing from InsertAccess or VerifyRolesSQL", object)
		}
	}
}
