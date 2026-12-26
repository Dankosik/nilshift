package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/stripenotice"
)

func main() {
	stripenotice.Command(jobregistry.StripePublication).Main()
}
