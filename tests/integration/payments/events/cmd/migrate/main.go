package main

import payments "example.com/backend/internal/platform/payments/paymentschema"

func main() {
	payments.EventsMigrations().Main()
}
