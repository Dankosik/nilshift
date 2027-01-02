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
// reserve connections on pool for non-cached queries. Returns
// sharedread.ErrConfig when pool is nil, reserve is negative, or life is nil,
// and proc.ErrRegistration when life is unowned or already sealed.
func Attach(life *proc.Scope, pool *pgxpool.Pool, reserve int32) (*sharedread.Source, error) {
	if pool == nil {
		return nil, sharedread.ErrConfig
	}
	if reserve < 0 {
		return nil, errors.Join(sharedread.ErrConfig, configuration.Field("Reserve", configerr.OutOfRange))
	}
	limit := 1
	if capacity := pool.Stat().MaxConns(); capacity > reserve {
		limit = int(capacity - reserve)
	}
	return sharedread.Attach(life, limit)
}
