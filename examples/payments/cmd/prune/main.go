package main

import (
	"example.com/backend/examples/payments/maintenance"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/paymentstate"
)

func main() {
	jobs.PruneCommand{Owner: paymentstate.Owner, Scope: maintenance.ReconciliationChecks()}.Main()
}
