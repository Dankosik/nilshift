package main

import (
	"example.com/backend/examples/messaging/orders/internal/relayworker"
)

func main() {
	relayworker.Relay().Command(relayworker.ConfigFile).Main()
}
