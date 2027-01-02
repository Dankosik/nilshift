package privileges_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/mail/resenddelivery/internal/privileges"
)

func TestAttemptInsertColumnsMatchWorkerGrant(t *testing.T) {
	ddl, err := os.ReadFile("../../schema/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	_, grant, found := strings.Cut(string(ddl), "GRANT SELECT, INSERT (")
	columns, rest, closed := strings.Cut(grant, ")")
	statement, _, _ := strings.Cut(rest, ";")
	if !found || !closed || !strings.Contains(statement, "ON app.resend_attempts TO %I', worker_role)") {
		t.Fatal("missing worker insert grant on app.resend_attempts")
	}
	want := strings.Split(columns, ",")
	for i, column := range want {
		want[i] = "'" + strings.TrimSpace(column) + "'"
	}
	got := strings.Split(privileges.AttemptInsertColumns, ",")
	for i, column := range got {
		got[i] = strings.TrimSpace(column)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("attempt insert columns %v, installed grant has %v", got, want)
	}
}
