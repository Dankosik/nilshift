package main

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/stripenotice"
)

func main() {
	stripenotice.Command(outcome.Settlement(), nil).Main()
}
