package main

import (
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/stripepay"
)

func main() { stripepay.WorkerCommand(payworker.LocalSettlement(), nil).Main() }
