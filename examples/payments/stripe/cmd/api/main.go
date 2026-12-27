package main

import (
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/internal/platform/paymentstate"
	"example.com/backend/internal/platform/pgapi"
)

func main() {
	pgapi.Command(paymentstate.StripeOwner, app.RunStripe)
}
