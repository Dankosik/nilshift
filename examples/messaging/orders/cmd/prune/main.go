package main

import (
	"example.com/backend/examples/messaging/orders/maintenance"
	"example.com/backend/internal/platform/jobs"
)

func main() {
	jobs.PruneCommand{Owner: "orders", Scope: maintenance.DraftChecks()}.Main()
}
