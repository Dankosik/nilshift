package producer_test

import (
	"context"

	"example.com/backend/internal/platform/postgres"
)

func requirements(db postgres.Observer) (postgres.Checks, error) {
	return postgres.Checks{
		Schema: func(ctx context.Context) error { return checkApprovalHistory(ctx, db.Pool) },
		Access: func(ctx context.Context) error { return postgres.CheckWriteAccess(ctx, db.Pool, approvalAccess) },
	}, nil
}
