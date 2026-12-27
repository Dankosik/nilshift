package main

import (
	"example.com/backend/examples/payments/stripe/webhook"
	"example.com/backend/internal/platform/pgapi"
)

func main() {
	pgapi.Command("payments-stripe-webhook", webhook.Run)
}
