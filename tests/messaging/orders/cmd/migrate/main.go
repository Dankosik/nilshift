package main

import (
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/messaging/orders"
)

func main() {
	producer := jobsmigrate.AppProducer("orders", migrate.Input{FS: orders.MigrationsFS, VerifySQL: orders.VerifySQL})
	producer.WithChecks(migrate.Receipts()).Main()
}
