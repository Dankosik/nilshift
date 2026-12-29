package main

import "example.com/backend/tests/integration/invitations/events/worker"

func main() {
	worker.Relay().Command("tests/integration/invitations/events/cmd/worker/worker.yaml").Main()
}
