package main

import (
	"net/http"

	"example.org/museum/display"
	"example.org/museum/internal/platform/postgres"
	"example.org/museum/internal/platform/proc"
	"example.org/museum/internal/platform/web/pgapi"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	pgapi.MainPublicHTTPS(display.Profile, func(mux *http.ServeMux, pool *pgxpool.Pool, c display.Config, life *proc.Scope) (postgres.Checks, error) {
		return display.Mount(mux, pool, c, life, nil)
	})
}
