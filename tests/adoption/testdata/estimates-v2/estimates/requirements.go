package estimates

import (
	"context"

	"example.com/backend/internal/platform/postgres"
)

func requirements(db postgres.Observer) (postgres.Checks, error) {
	return managementChecks(db, func(ctx context.Context) error {
		return postgres.CheckWriteAccess(ctx, db.Pool, managementAccess)
	})
}
