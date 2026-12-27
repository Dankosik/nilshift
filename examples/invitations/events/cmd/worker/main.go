package main

import "example.com/backend/examples/invitations/events/worker"

func main() {
	worker.Relay().Command("examples/invitations/events/cmd/worker/worker.yaml").Main()
}
