package main

import (
	"example.com/backend/tests/messaging/orders/internal/expiryworker"
	"example.com/backend/tests/messaging/orders/internal/jobregistry"
)

func main() {
	expiryworker.Main(jobregistry.Local)
}
