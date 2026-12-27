package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewOperatorPool(ctx context.Context, owner string, cfg Config) (*pgxpool.Pool, error) {
	return runtimePool(ctx, owner, owner+"_operator", writePrimary, cfg)
}
