package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/examples/payments/internal/stripepay"
)

func main() { stripepay.ReconcileCommand(jobregistry.StripePublication).Main() }
