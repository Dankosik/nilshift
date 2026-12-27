package main

import (
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/jobs/webhooks/receiver"
	"example.com/backend/internal/platform/bearerapi"
)

func main() {
	bearerapi.MainPrepared(app.Options(), receiver.Prepare)
}
