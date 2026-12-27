package schema_test

import (
	"os"
	"strings"
	"testing"

	"example.com/backend/internal/platform/versionsweep/schema"
)

func TestStandardCursorMatchesInstalledSchema(t *testing.T) {
	data, err := os.ReadFile("../schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	ddl := string(data)
	for _, statement := range []string{"CREATE TABLE ", "INSERT INTO ", "ON "} {
		if !strings.Contains(ddl, statement+schema.StandardTable+" ") {
			t.Errorf("default cursor %s missing from %s in installed schema", schema.StandardTable, statement)
		}
	}
	if strings.Contains(ddl, schema.AttachmentTable) {
		t.Fatal("default schema must leave the existing attachment cursor untouched")
	}
}
