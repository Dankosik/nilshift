package main

import (
	"example.com/backend/examples/worker/schema"
	"example.com/backend/internal/platform/jobs/jobsmigrate"
	"example.com/backend/internal/platform/postgres/migrate"
)

func main() {
	jobsmigrate.AppProducer("fulfillment", migrate.Input{
		FS:        schema.Files,
		VerifySQL: schema.Verify,
	}).Main()
}
