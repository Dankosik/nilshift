package main

import (
	"time"

	"example.com/backend/examples/tickets/internal/app"
	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.Main(bearerapi.Options{
		Owner: "tickets", ServiceName: "tickets", StartupTimeout: 3 * time.Second,
		Scope: app.ReadScope, WriteReserve: svc.WriteReserve,
	}, app.Mount)
}
