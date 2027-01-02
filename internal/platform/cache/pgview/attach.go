// Package pgview binds sharedread.Source concurrency limits to a PostgreSQL
// connection pool while reserving capacity for direct queries.
package pgview

import (
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
)

var configuration = configerr.New("pgview")

// Attach creates a *sharedread.Source registered on life whose source
// concurrency limit is max(1, pool.Stat().MaxConns()-reserve), preserving
// reserve connections on pool for non-cached queries.
func Attach(life *proc.Scope, pool *pgxpool.Pool, reserve int32) (*sharedread.Source, error) {
	if pool == nil {
		return nil, sharedread.ErrConfig
	}
	if reserve < 0 {
		return nil, errors.Join(sharedread.ErrConfig, configuration.Field("Reserve", configerr.OutOfRange))
	}
	capacity := pool.Stat().MaxConns()
	return sharedread.Attach(life, int(max(1, capacity-reserve)))
}
