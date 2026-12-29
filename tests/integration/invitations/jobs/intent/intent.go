package intent

import (
	"time"

	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/tests/integration/invitations/notice"
)

func InvitationV1() mail.TemplateRef {
	return mail.TemplateRef{Name: "invitation", Version: 1}
}

func DeliverySpec(mail notice.Mail, start time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: mail.DeliveryKey,
		SourceKind:  "invitation",
		SourceID:    mail.InvitationID,
		Template:    InvitationV1(),
		SendBy:      start.Add(24 * time.Hour),
	}
}
