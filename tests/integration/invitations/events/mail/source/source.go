package source

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/jobs/prepare"
	invmailv1 "example.com/backend/tests/integration/invitations/rpc/gen/invitationsmailv1"
)

func Prepare(ctx context.Context, source invmailv1.InvitationsMailServiceClient, d mailworker.Delivery) (mailworker.Prepared, error) {
	reply, err := source.GetInvitationMailData(ctx, &invmailv1.GetInvitationMailDataRequest{
		InvitationId: new(d.SourceID),
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound:
			return mailworker.Cancel("not_found"), nil
		case codes.Canceled:
			if ctx.Err() == context.Canceled {
				return mailworker.Prepared{}, context.Canceled
			}
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		default:
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		}
	}
	if reply.GetInvitationId() != d.SourceID {
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
	switch reply.GetStatus() {
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED:
		return mailworker.Cancel("revoked"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_EXPIRED:
		return mailworker.Cancel("expired"), nil
	case invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE:
		recipient := reply.GetRecipientEmail()
		if !strict.ValidBareEmail(recipient) {
			return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
		}
		return prepare.Render(d, recipient)
	default:
		return mailworker.Retry(mailworker.ErrSourceUnavailable), nil
	}
}
