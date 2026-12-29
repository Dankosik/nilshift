package source_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/mail"
	mailtemplate "example.com/backend/internal/platform/mail/template"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/resendremote"
	"example.com/backend/internal/platform/service"
	mailsource "example.com/backend/tests/integration/invitations/events/mail/source"
	invmailv1 "example.com/backend/tests/integration/invitations/rpc/gen/invitationsmailv1"
)

type stubSource func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error)

func (f stubSource) GetInvitationMailData(ctx context.Context, req *invmailv1.GetInvitationMailDataRequest, opts ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
	return f(ctx, req, opts...)
}

func TestPrepareRemoteOutcomes(t *testing.T) {
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	delivery := mailworker.Delivery{
		ID:       "019ff8c0-7248-795e-8260-53bec31e66aa",
		SourceID: invID,
		Template: mail.TemplateRef{Name: "invitation", Version: 1},
	}

	got, err := mailsource.Prepare(t.Context(), stubSource(func(_ context.Context, req *invmailv1.GetInvitationMailDataRequest, _ ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		if req.GetInvitationId() != invID {
			t.Fatalf("unexpected invitation_id %q", req.GetInvitationId())
		}
		return &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil
	}), delivery)
	if err != nil || !got.IsReady() {
		t.Fatalf("active prepare = (%+v, %v)", got, err)
	}
	msg, err := got.Message(delivery)
	if err != nil || msg.To != "colleague@example.test" ||
		!strings.Contains(msg.Text, invID) || !strings.Contains(msg.HTML, "<code>"+invID+"</code>") {
		t.Fatalf("active message = (%+v, %v)", msg, err)
	}

	for _, tc := range []struct {
		name   string
		reply  *invmailv1.GetInvitationMailDataResponse
		rpcErr error
		reason string
	}{
		{
			name: "revoked",
			reply: &invmailv1.GetInvitationMailDataResponse{
				InvitationId: new(invID),
				Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED.Enum(),
			},
			reason: "revoked",
		},
		{
			name: "expired",
			reply: &invmailv1.GetInvitationMailDataResponse{
				InvitationId: new(invID),
				Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_EXPIRED.Enum(),
			},
			reason: "expired",
		},
		{
			name:   "not_found",
			rpcErr: status.Error(codes.NotFound, "not_found"),
			reason: "not_found",
		},
	} {
		t.Run("cancel/"+tc.name, func(t *testing.T) {
			p, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
				return tc.reply, tc.rpcErr
			}), delivery)
			reason, canceled := p.CancelReason()
			if err != nil || p.IsReady() || !canceled || reason != tc.reason {
				t.Fatalf("%s: got (%+v, %v), want Cancel(%q)", tc.name, p, err, tc.reason)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		reply  *invmailv1.GetInvitationMailDataResponse
		rpcErr error
	}{
		{"unavailable", nil, status.Error(codes.Unavailable, "unavailable")},
		{"deadline", nil, status.Error(codes.DeadlineExceeded, "timeout")},
		{"remote_canceled_while_live", nil, status.Error(codes.Canceled, "remote canceled")},
		{"permission_denied", nil, status.Error(codes.PermissionDenied, "forbidden")},
		{"mismatched_id", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new("019ff8c0-7248-795e-8260-53bec31e66a2"),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil},
		{"active_without_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId: new(invID),
			Status:       invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
		}, nil},
		{"active_blank_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("   "),
		}, nil},
		{"active_malformed_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("not-an-email"),
		}, nil},
		{"active_display_name_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("Alice <colleague@example.test>"),
		}, nil},
		{"active_padded_email", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new(" colleague@example.test "),
		}, nil},
		{"unspecified_status", &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_UNSPECIFIED.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil},
	} {
		t.Run("retry/"+tc.name, func(t *testing.T) {
			p, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
				return tc.reply, tc.rpcErr
			}), delivery)
			if err != nil || p.IsReady() || !errors.Is(p.RetryErr(), mailworker.ErrSourceUnavailable) {
				t.Fatalf("%s: got (%+v, %v), want Retry(ErrSourceUnavailable)", tc.name, p, err)
			}
		})
	}

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := mailsource.Prepare(canceledCtx, stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		return nil, status.Error(codes.Canceled, "canceled")
	}), delivery); !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown cancel returned %v, want context.Canceled", err)
	}

	badTemplate := delivery
	badTemplate.Template.Version = 99
	if _, err := mailsource.Prepare(t.Context(), stubSource(func(context.Context, *invmailv1.GetInvitationMailDataRequest, ...grpc.CallOption) (*invmailv1.GetInvitationMailDataResponse, error) {
		return &invmailv1.GetInvitationMailDataResponse{
			InvitationId:   new(invID),
			Status:         invmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
			RecipientEmail: new("colleague@example.test"),
		}, nil
	}), badTemplate); !errors.Is(err, mailtemplate.ErrUnknown) {
		t.Fatalf("unknown template version returned %v, want ErrUnknown", err)
	}
}

func TestWorkerConfigLoadsExampleYAML(t *testing.T) {
	cfg, err := service.Load[resendremote.Config]("../cmd/worker/worker.yaml")
	if err != nil {
		t.Fatalf("worker.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "mail" || cfg.Postgres.User != "mail_worker" ||
		cfg.Source.ServerName != "invitations-mail.backend.internal" || cfg.Source.TimeoutMillis != 1500 {
		t.Fatalf("unexpected worker.yaml config: %+v", cfg)
	}
}
