package pgview

import (
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/sharedread"
)

var configuration = configerr.New("pgview")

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
