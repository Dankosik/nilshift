package permits

import "example.org/rolehandoff/internal/platform/postgres"

const issuerGrantSQL = `SELECT FROM app.permit_issuer WHERE tenant_id = $1 AND account_id = $2`

const replayGrantSQL = issuerGrantSQL + `
	UNION ALL SELECT FROM app.permit_viewer WHERE tenant_id = $1 AND account_id = $2`

func accessTables() []postgres.TableAccess {
	return []postgres.TableAccess{
		{Table: "app.permit_issuer", Select: true, Update: []string{"lock_anchor"}},
		{Table: "app.permit_viewer", Select: true},
	}
}
