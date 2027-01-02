package main

import (
	"example.com/backend/internal/platform/mail/mailmigrate"
	"example.com/backend/tests/integration/booking/jobs"
	"example.com/backend/tests/integration/booking/schema"
)

func main() {
	mailmigrate.AppProducer("booking", schema.Migrations(), jobs.Migrations()).Main()
}
