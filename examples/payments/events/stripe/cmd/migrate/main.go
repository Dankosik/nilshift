package main

import payments "example.com/backend/internal/platform/paymentschema"

func main() { payments.StripeEventsMigrations().Main() }
