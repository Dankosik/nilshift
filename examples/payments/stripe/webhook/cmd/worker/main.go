package main

import (
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripenotice"
)

func main() {
	stripenotice.Command(payworker.LocalSettlement(), nil).Main()
}
