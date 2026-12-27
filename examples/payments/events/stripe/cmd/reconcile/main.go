package main

import (
	"example.com/backend/examples/payments/events/outcome"
	"example.com/backend/internal/platform/stripepay"
)

func main() { stripepay.ReconcileCommand(outcome.Settlement(), nil).Main() }
