package privileges_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/mail/resenddelivery/internal/privileges"
	"example.com/backend/internal/platform/postgres"
)

func TestWorkerTablesMatchSchemaGrants(t *testing.T) {
	ddlBytes, err := os.ReadFile("../../schema/schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	ddl := string(ddlBytes)
	_, grant, found := strings.Cut(ddl, "GRANT SELECT, INSERT (")
	columns, rest, closed := strings.Cut(grant, ")")
	updatePrefix, afterUpdate, hasUpdate := strings.Cut(rest, "UPDATE (")
	updateCols, afterUpdateCols, closedUpdate := strings.Cut(afterUpdate, ")")
	statement, _, _ := strings.Cut(afterUpdateCols, ";")
	if !found || !closed || !hasUpdate || !closedUpdate ||
		strings.TrimSpace(updatePrefix) != "," ||
		!strings.Contains(statement, "ON app.resend_attempts TO %I', worker_role)") {
		t.Fatal("missing worker grant on app.resend_attempts")
	}
	if !strings.Contains(ddl, "GRANT SELECT, INSERT ON app.resend_bindings, app.mail_delivered TO %I', worker_role)") {
		t.Fatal("missing worker grant on app.resend_bindings and app.mail_delivered")
	}

	wantInsert := splitTrimmed(columns)
	wantUpdate := splitTrimmed(updateCols)

	tables := privileges.WorkerTables()
	if len(tables) != 3 {
		t.Fatalf("WorkerTables() len = %d, want 3", len(tables))
	}
	byTable := make(map[string]postgres.TableAccess, len(tables))
	for _, table := range tables {
		if !table.Valid() {
			t.Errorf("invalid worker table privilege spec: %+v", table)
		}
		if _, dup := byTable[table.Table]; dup {
			t.Fatalf("duplicate worker table privilege spec for %s", table.Table)
		}
		byTable[table.Table] = table
	}

	attempts, ok := byTable["app.resend_attempts"]
	if !ok || !attempts.Select || attempts.Insert || len(attempts.SelectColumns) != 0 {
		t.Fatalf("unexpected app.resend_attempts spec: %+v", attempts)
	}
	gotInsert := slices.Clone(attempts.InsertColumns)
	gotUpdate := slices.Clone(attempts.Update)
	slices.Sort(wantInsert)
	slices.Sort(gotInsert)
	slices.Sort(wantUpdate)
	slices.Sort(gotUpdate)
	if !slices.Equal(gotInsert, wantInsert) {
		t.Errorf("attempt insert columns %v, installed grant has %v", gotInsert, wantInsert)
	}
	if !slices.Equal(gotUpdate, wantUpdate) {
		t.Errorf("attempt update columns %v, installed grant has %v", gotUpdate, wantUpdate)
	}

	for _, name := range []string{"app.resend_bindings", "app.mail_delivered"} {
		spec, ok := byTable[name]
		if !ok || !spec.Select || !spec.Insert || len(spec.SelectColumns) != 0 || len(spec.InsertColumns) != 0 || len(spec.Update) != 0 {
			t.Errorf("unexpected %s spec: %+v", name, spec)
		}
	}
}

func splitTrimmed(raw string) []string {
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		parts[i] = strings.TrimSpace(part)
	}
	return parts
}
