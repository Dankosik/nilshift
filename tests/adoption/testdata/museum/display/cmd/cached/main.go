package main

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/museum/display"
	"example.org/museum/internal/platform/pgapi"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/redis"
	"example.org/museum/internal/platform/valkeyview"
)

type config struct {
	display.Config `yaml:",inline"`
	Cache          redis.Config `yaml:"Cache"`
}

func main() {
	pgapi.MainHTTPS(display.Profile, func(_ context.Context, mux *http.ServeMux, pool *pgxpool.Pool, c config, life *proc.Scope) (func(context.Context) error, error) {
		client, err := valkeyview.AttachWithTimeouts(life, &c.Cache, valkeyview.Timeouts{Get: 200 * time.Millisecond, Write: 200 * time.Millisecond})
		if err != nil {
			return nil, err
		}
		return display.Mount(mux, pool, c.Config, life, valkeyview.JSON[display.Card](client, time.Minute))
	})
}
