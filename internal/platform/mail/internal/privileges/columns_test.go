package privileges_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/mail/internal/privileges"
)

func TestDeliveryColumnsMatchInstalledGrants(t *testing.T) {
	for _, grant := range []struct{ file, operation, columns string }{
		{"enqueue_app.sql", "GRANT INSERT", privileges.DeliveryInsertColumns},
		{"enqueue_worker.sql", "GRANT INSERT", privileges.DeliveryInsertColumns},
		{"schema.sql", "GRANT SELECT, UPDATE", privileges.DeliveryUpdateColumns},
	} {
		ddl, err := os.ReadFile("../../mailenqueue/" + grant.file)
		if err != nil {
			t.Fatal(err)
		}
		_, clause, found := strings.Cut(string(ddl), grant.operation+" (")
		list, _, closed := strings.Cut(clause, ") ON app.mail_deliveries TO ")
		if !found || !closed {
			t.Fatalf("%s: missing %s on app.mail_deliveries", grant.file, grant.operation)
		}
		want := strings.Split(list, ",")
		for i, column := range want {
			want[i] = "'" + strings.TrimSpace(column) + "'"
		}
		got := strings.Split(grant.columns, ",")
		for i := range got {
			got[i] = strings.TrimSpace(got[i])
		}
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: checked columns %v, granted %v", grant.file, got, want)
		}
	}
}
