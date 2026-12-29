package main

import (
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/tests/messaging/orders/maintenance"
)

func main() {
	jobs.PruneCommand{Owner: "orders", Scope: maintenance.DraftChecks()}.Main()
}
