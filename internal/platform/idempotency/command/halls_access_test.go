package command_test

import "example.com/backend/internal/platform/postgres"

const editorGrant = `SELECT FROM app.hall_editor WHERE tenant_id=$1 AND hall_id=$2 AND account_id=$3`

const replayGrant = editorGrant + `
	UNION ALL SELECT FROM app.hall_viewer WHERE tenant_id=$1 AND hall_id=$2 AND account_id=$3`

func GrantTables() []postgres.TableAccess {
	return []postgres.TableAccess{
		{Table: "app.hall_editor", Select: true, Update: []string{"lock_anchor"}},
		{Table: "app.hall_viewer", Select: true},
	}
}
