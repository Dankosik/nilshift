package main

import (
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/internal/platform/pgapi"
)

func main() {
	pgapi.Command("paystripe", app.RunStripe)
}
