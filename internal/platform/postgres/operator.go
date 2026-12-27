package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewJobCleanupPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_cleanup", writePrimary, cfg))
}

func NewOperatorPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return openPrepared(prepareRuntimePool(ctx, owner, owner+"_operator", writePrimary, cfg))
}
