package main

import payments "example.com/backend/internal/platform/payments/schema"

func main() {
	payments.EventsMigrations().Main()
}
