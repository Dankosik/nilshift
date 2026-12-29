package main

import (
	"time"

	"example.com/backend/examples/invitations"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/postgres"
)

func main() {
	bearerapi.Main(bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Writes: []postgres.WriteBudget{postgres.DefaultWriteBudget()},
	}, invitations.Mount)
}
