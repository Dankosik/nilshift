package main

import (
	"time"

	"example.com/backend/examples/tickets/internal/app"
	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
)

func main() {
	bearerapi.Main(bearerapi.Options{
		Owner: "tickets", ServiceName: "tickets", StartupTimeout: 3 * time.Second,
		PerRouteScopes: true, Writes: []postgres.WriteBudget{svc.Writes()},
	}, app.Mount)
}
