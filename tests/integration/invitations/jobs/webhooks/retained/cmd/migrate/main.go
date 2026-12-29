package main

import "example.com/backend/tests/integration/invitations/jobs/webhooks"

func main() {
	webhooks.RetainedTrackingMigrations().Main()
}
