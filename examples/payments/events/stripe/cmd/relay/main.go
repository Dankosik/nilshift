package main

import "example.com/backend/examples/payments/events/stripe/relay"

func main() {
	relay.Runner().Command("").Main()
}
