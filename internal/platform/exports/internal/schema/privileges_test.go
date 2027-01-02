package schema_test

import (
	"os"
	"slices"
	"strings"
	"testing"
	"unicode"

	"example.com/backend/internal/platform/exports/internal/schema"
)

func TestWritePrivilegesMatchInstalledSchema(t *testing.T) {
	ddl, err := os.ReadFile("../../exportjob/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	parseColumns := func(list string) []string {
		columns := strings.FieldsFunc(list, func(r rune) bool {
			return r == ',' || r == '\'' || unicode.IsSpace(r)
		})
		slices.Sort(columns)
		return columns
	}
	for _, grant := range []struct{ privilege, columns, role string }{
		{"INSERT", schema.ProducerInsertColumns, "app_role"},
		{"UPDATE", schema.WorkerUpdateColumns, "worker_role"},
	} {
		_, clause, found := strings.Cut(string(ddl), "GRANT SELECT, "+grant.privilege+" (")
		columns, target, closed := strings.Cut(clause, ")")
		if !found || !closed || !strings.HasPrefix(strings.TrimSpace(target), "ON app.export_runs TO %I', "+grant.role+");") {
			t.Fatalf("missing %s grant for %s", grant.privilege, grant.role)
		}
		if got, want := parseColumns(grant.columns), parseColumns(columns); !slices.Equal(got, want) {
			t.Errorf("%s columns = %v, installed grant has %v", grant.privilege, got, want)
		}
	}
}
