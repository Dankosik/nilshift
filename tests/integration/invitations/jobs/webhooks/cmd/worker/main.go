package main

import (
	"example.com/backend/internal/platform/mail/resenddelivery"
	"example.com/backend/tests/integration/invitations/jobs/prepare"
)

func main() {
	resenddelivery.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Command("invitations", "").Main()
}
