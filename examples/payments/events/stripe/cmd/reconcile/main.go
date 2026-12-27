package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	"example.com/backend/internal/platform/stripepay"
)

func main() { stripepay.ReconcileCommand(jobregistry.StripePublication).Main() }
