package main

import (
	"net/http"
	"time"

	"example.org/museum/display"
	"example.org/museum/internal/platform/pgapi"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/redis"
	"example.org/museum/internal/platform/valkeyview"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9/logging"
)

type config struct {
	display.Config `yaml:",inline"`
	Cache          redis.Config `yaml:"Cache"`
}

func main() {
	logging.Disable()
	pgapi.MainPublicHTTPS(display.Profile, func(mux *http.ServeMux, pool *pgxpool.Pool, c config, life *proc.Scope) (pgapi.Checks, error) {
		client, err := valkeyview.AttachWithTimeouts(life, &c.Cache, valkeyview.Timeouts{Get: 200 * time.Millisecond, Write: 200 * time.Millisecond})
		if err != nil {
			return pgapi.Checks{}, err
		}
		return display.Mount(mux, pool, c.Config, life, valkeyview.JSON[display.Card](client, time.Minute))
	})
}
