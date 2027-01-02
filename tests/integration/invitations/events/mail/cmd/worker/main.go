package main

import (
	"example.com/backend/internal/platform/mail/resendremote"
	"example.com/backend/tests/integration/invitations/events/mail/source"
	invmailv1 "example.com/backend/tests/integration/invitations/rpc/gen/invitationsmailv1"
)

func main() {
	resendremote.Command("mail", "tests/integration/invitations/events/mail/cmd/worker/worker.yaml",
		"invitations", invmailv1.NewInvitationsMailServiceClient, source.Prepare).Main()
}
