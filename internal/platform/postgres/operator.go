package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewJobCleanupPool opens a writable primary pool for the owner_cleanup role.
func NewJobCleanupPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_cleanup", writePrimary, cfg))
}

// NewOperatorPool opens a writable primary pool for the owner_operator role.
func NewOperatorPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_operator", writePrimary, cfg))
}
