package main

import "example.com/backend/examples/invitations/jobs/webhooks"

func main() {
	webhooks.ExistingTrackingMigrations().Main()
}
