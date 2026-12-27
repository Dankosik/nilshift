package main

import (
	"example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/resendremote"
)

func main() {
	resendremote.Command("mail", "examples/invitations/events/mail/cmd/worker/worker.yaml",
		"invitations", invmailv1.NewInvitationsMailServiceClient, source.Prepare).Main()
}
