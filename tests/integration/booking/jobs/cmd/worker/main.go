package main

import (
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/tests/integration/booking/jobs/prepare"
)

func main() {
	resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Command("booking", "tests/integration/booking/jobs/cmd/worker/worker.yaml").Main()
}
