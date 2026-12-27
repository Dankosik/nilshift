package main

import "example.com/backend/examples/payments/events/worker"

func main() {
	worker.Relay().Command("examples/payments/events/cmd/relay/relay.yaml").Main()
}
