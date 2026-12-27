package main

import (
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/mail/resenddelivery"
)

func main() {
	resenddelivery.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Main("invitations", "")
}
