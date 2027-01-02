package subscriber

import (
	"example.com/backend/internal/platform/mail/mailenqueue"
	"example.com/backend/internal/platform/messaging/inbox/inboxmail"
	"example.com/backend/internal/platform/messaging/inbox/runner"
	"example.com/backend/tests/integration/invitations/events/contract"
	"example.com/backend/tests/integration/invitations/jobs/intent"
	"example.com/backend/tests/integration/invitations/notice"
)

const (
	LogicalConsumer = "mail.invitation_created"
	DefaultDurable  = "MAIL_INVITATION_CREATED"
)

func New() (inboxmail.Delivery, error) {
	return inboxmail.New(LogicalConsumer, contract.DecodeCreated, func(inv contract.InvitationCreated) mailenqueue.Spec {
		return intent.DeliverySpec(notice.Initial(inv.InvitationID), inv.OccurredAt)
	})
}

func Runner() runner.Subscriber[runner.Config] {
	return inboxmail.Subscriber("mail", "mail-subscriber", contract.Stream, string(contract.Created), New)
}
