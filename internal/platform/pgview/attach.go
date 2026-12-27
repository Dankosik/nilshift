package pgview

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/sharedread"
)

func Attach(life *proc.Scope, pool *pgxpool.Pool, reserve int32) (*sharedread.Source, error) {
	if pool == nil || reserve < 0 {
		return nil, sharedread.ErrConfig
	}
	capacity := pool.Stat().MaxConns()
	if capacity < 1 {
		return nil, sharedread.ErrConfig
	}
	return sharedread.Attach(life, int(max(1, capacity-reserve)))
}
