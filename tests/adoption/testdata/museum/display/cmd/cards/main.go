package main

import (
	"context"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.org/museum/display"
	"example.org/museum/internal/platform/pgapi"
	"example.org/museum/internal/platform/proc"
)

func main() {
	pgapi.MainHTTPS(display.Profile, func(_ context.Context, mux *http.ServeMux, pool *pgxpool.Pool, c display.Config, life *proc.Scope) (func(context.Context) error, error) {
		return display.Mount(mux, pool, c, life, nil)
	})
}
