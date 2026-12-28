package privileges_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/jobs/privileges"
)

func TestVerifyRolesSQLCoversRiverPrivileges(t *testing.T) {
	sql := privileges.VerifyRolesSQL
	for _, want := range []string{
		"has_schema_privilege(login, 'app', 'USAGE')",
		"NOT has_schema_privilege(login, 'app', 'CREATE')",
		"NOT has_schema_privilege(login, 'migrations', 'USAGE,CREATE')",
		"has_sequence_privilege(login, 'app.river_job_id_seq', 'USAGE') = enqueue",
		"NOT has_sequence_privilege(login, 'app.river_job_id_seq', 'SELECT,UPDATE')",
		"has_function_privilege(login, 'app.river_job_state_in_bitmask(bit, app.river_job_state)', 'EXECUTE') = enqueue",
		"NOT has_table_privilege(login, attrelid, 'TRIGGER,TRUNCATE,MAINTAIN')",
		"NOT has_column_privilege(login, attrelid, attnum, 'REFERENCES')",
		"'app.river_job'::regclass",
		"'app.river_queue'::regclass",
		"'app.river_leader'::regclass",
		"'app.river_migration'::regclass",
		"WHEN 'app.river_migration'::regclass THEN false",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("VerifyRolesSQL missing %q", want)
		}
	}
}
