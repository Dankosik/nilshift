package main

import (
	"time"

	"example.com/backend/examples/invitations/invitationshttp"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web/bearerapi"
)

func main() {
	bearerapi.Main(bearerapi.Options{
		Owner: "invitations", ServiceName: "invitations", StartupTimeout: 3 * time.Second,
		Writes: []postgres.WriteBudget{postgres.DefaultWriteBudget()},
	}, invitationshttp.Mount)
}
