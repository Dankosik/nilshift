package main

import (
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/resenddelivery"
)

func main() {
	resenddelivery.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Main("invitations", "")
}
