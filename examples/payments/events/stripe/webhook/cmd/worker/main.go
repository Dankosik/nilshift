package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/internal/platform/stripenotice"
)

func main() {
	stripenotice.Command(jobregistry.StripePublication).Main()
}
