package main

import (
	"example.com/backend/tests/messaging/orders/internal/relayworker"
)

func main() {
	relayworker.Relay().Command(relayworker.ConfigFile).Main()
}
