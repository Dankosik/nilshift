package main

import (
	"example.com/backend/examples/messaging/orders"
	"example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	producer := jobsmigrate.AppProducer("orders", migrate.Input{FS: orders.MigrationsFS, VerifySQL: orders.VerifySQL})
	migrate.WithReceiptVerification(producer).Main()
}
