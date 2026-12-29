package main

import (
	"time"

	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/integration/tickets/internal/app"
	"example.com/backend/tests/integration/tickets/internal/svc"
)

func main() {
	bearerapi.Main(bearerapi.Options{
		Owner: "tickets", ServiceName: "tickets", StartupTimeout: 3 * time.Second,
		Writes: []postgres.WriteBudget{svc.Writes()},
	}, app.Mount)
}
