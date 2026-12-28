package main

import "example.com/backend/internal/platform/stripepay/receiver"

func main() {
	receiver.Main("payments-stripe-webhook")
}
