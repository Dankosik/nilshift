package main

import "example.com/backend/examples/payments/internal/stripenotice"

func main() {
	stripenotice.Command(nil).Main()
}
