package migrate_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/versionsweep/migrate"
	"example.com/backend/internal/platform/versionsweep/schema"
)

func TestCursorPrivilegesAndProgressUseTheSameRelation(t *testing.T) {
	for table, query := range map[string]string{
		schema.StandardTable:   migrate.VerifyVersionScanSQL,
		schema.AttachmentTable: migrate.VerifyAttachmentScanSQL,
	} {
		if !strings.Contains(query, "'"+table+"'::regclass") || !strings.Contains(query, "FROM "+table+" WHERE singleton") {
			t.Errorf("cursor check does not verify both grants and progress for %s", table)
		}
	}
}
