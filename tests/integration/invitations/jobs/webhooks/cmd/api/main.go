package main

import (
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/jobs/webhooks/receiver"
)

func main() {
	bearerapi.MainPrepared(app.Options(), receiver.Prepare)
}
