package main

import (
	"net/http"
	"time"

	"example.org/museum/display"
	"example.org/museum/internal/platform/cache/redis"
	"example.org/museum/internal/platform/cache/valkeyview"
	"example.org/museum/internal/platform/postgres"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/web/pgapi"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9/logging"
)

type config struct {
	display.Config `yaml:",inline"`
	Cache          redis.Config `yaml:"Cache"`
}

func main() {
	logging.Disable()
	pgapi.MainPublicHTTPSPrepared(display.Profile, func(c config, life *proc.Scope) (pgapi.BuildAPI, error) {
		client, err := valkeyview.AttachWithTimeouts(life, &c.Cache, valkeyview.Timeouts{Get: 200 * time.Millisecond, Write: 200 * time.Millisecond})
		if err != nil {
			return nil, err
		}
		copies := valkeyview.JSON[display.Card](client, time.Minute)
		return func(mux *http.ServeMux, pool *pgxpool.Pool) (postgres.Checks, error) {
			return display.Mount(mux, pool, c.Config, life, copies)
		}, nil
	})
}
