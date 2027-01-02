package jobsmigrate_test

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"unicode"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/jobs/privileges"
	pgmigrate "example.com/backend/internal/platform/postgres/migrate"
)

func TestRiverApplyRejectsInvalidInputsAndPreservesContext(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := jobsmigrate.Apply(canceled, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply(canceled) = %v, want context.Canceled", err)
	}
	if err := jobsmigrate.Apply(t.Context(), nil); !errors.Is(err, pgmigrate.ErrSources) {
		t.Fatalf("Apply(nil pool) = %v, want ErrSources", err)
	}
	input := pgmigrate.Input{FS: fstest.MapFS{
		"00001_river.sql": &fstest.MapFile{Data: []byte("-- +goose Up\nSELECT 1;")},
	}}
	riverOnly := jobsmigrate.AppProducer("lab", input)
	riverOnly.Roles = []string{"worker"}
	if _, err := riverOnly.Plan(); !errors.Is(err, pgmigrate.ErrSources) {
		t.Fatalf("river.app_producer accepted worker-only roles: %v", err)
	}
}

func TestVerifyRolesSQLMatchesRiverMigrations(t *testing.T) {
	parseCols := func(list string) []string {
		cols := strings.FieldsFunc(list, func(r rune) bool {
			return r == ',' || r == '\'' || unicode.IsSpace(r)
		})
		slices.Sort(cols)
		return cols
	}
	cutBetween := func(t *testing.T, src, start, end string) string {
		t.Helper()
		_, after, ok := strings.Cut(src, start)
		if !ok {
			t.Fatalf("missing prefix %q", start)
		}
		got, _, ok := strings.Cut(after, end)
		if !ok {
			t.Fatalf("missing suffix %q after %q", end, start)
		}
		return got
	}
	schemaRaw, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	appRaw, err := os.ReadFile("enqueue_app.sql")
	if err != nil {
		t.Fatal(err)
	}
	schemaSQL := string(schemaRaw)
	appSQL := string(appRaw)
	verifySQL := privileges.VerifyRolesSQL

	jobInsertSchema := parseCols(cutBetween(t, schemaSQL, "GRANT SELECT, INSERT (", "), UPDATE (kind) ON app.river_job"))
	jobInsertApp := parseCols(cutBetween(t, appSQL, "GRANT SELECT, INSERT (", "), UPDATE (kind) ON app.river_job"))
	jobInsertVerify := parseCols(cutBetween(t, verifySQL, "WHEN 'app.river_job'::regclass THEN enqueue AND attname IN (", ")"))
	if !slices.Equal(jobInsertSchema, jobInsertVerify) || !slices.Equal(jobInsertApp, jobInsertVerify) {
		t.Errorf("river_job INSERT mismatch: schema=%v app=%v verify=%v", jobInsertSchema, jobInsertApp, jobInsertVerify)
	}

	jobUpdateSchema := parseCols(cutBetween(t, schemaSQL, "GRANT UPDATE (", ") ON app.river_job"))
	jobUpdateVerify := parseCols(cutBetween(t, verifySQL, "(worker AND attname IN (", "))"))
	if !slices.Equal(jobUpdateSchema, jobUpdateVerify) {
		t.Errorf("river_job worker UPDATE mismatch: schema=%v verify=%v", jobUpdateSchema, jobUpdateVerify)
	}

	_, afterQueue, ok := strings.Cut(schemaSQL, "ON app.river_queue TO %I', worker_role);")
	if !ok {
		t.Fatal("missing river_queue grant in schema.sql")
	}
	leaderInsertSchema := parseCols(cutBetween(t, afterQueue, "GRANT SELECT, INSERT (", "), UPDATE (expires_at), DELETE ON app.river_leader"))
	leaderInsertVerify := parseCols(cutBetween(t, verifySQL, "WHEN 'app.river_leader'::regclass THEN worker AND attname IN (", ")"))
	if !slices.Equal(leaderInsertSchema, leaderInsertVerify) {
		t.Errorf("river_leader INSERT mismatch: schema=%v verify=%v", leaderInsertSchema, leaderInsertVerify)
	}

	if !strings.Contains(schemaSQL, "CREATE TRIGGER "+enqueue.AttemptGuardTrigger+" BEFORE UPDATE OF metadata ON app.river_job") ||
		!strings.Contains(schemaSQL, "NEW.metadata ? '"+enqueue.AttemptGuardKey+"'") {
		t.Errorf("schema.sql attempt guard must match enqueue constants trigger=%q key=%q", enqueue.AttemptGuardTrigger, enqueue.AttemptGuardKey)
	}
}
