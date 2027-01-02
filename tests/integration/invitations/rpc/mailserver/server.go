package mailserver

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/rpc/pgrpc"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/rpc/gen/invitationsmailv1"
)

type Handler struct {
	invitationsmailv1.UnimplementedInvitationsMailServiceServer
	inv svc.Invitations
}

func Options() pgpeer.Options {
	return pgpeer.Options{
		Name: "invitations", Database: pgpeer.Reader("invitation_mail_source"),
		Methods: peerapi.Allow(invitationsmailv1.InvitationsMailService_GetInvitationMailData_FullMethodName),
	}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return (svc.Invitations{DB: pool}).CheckMailSource(ctx)
}

func Mount(pool *pgxpool.Pool, _ *proc.Scope) (func(*grpc.Server), error) {
	handler := &Handler{inv: svc.Invitations{DB: pool}}
	return func(g *grpc.Server) {
		invitationsmailv1.RegisterInvitationsMailServiceServer(g, handler)
	}, nil
}

func (h *Handler) GetInvitationMailData(ctx context.Context, req *invitationsmailv1.GetInvitationMailDataRequest) (*invitationsmailv1.GetInvitationMailDataResponse, error) {
	if h == nil || h.inv.DB == nil {
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
	if _, ok := peer.Identity(ctx); !ok {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	id := req.GetInvitationId()
	if !strict.ValidUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	src, err := h.inv.MailSource(ctx, id)
	if err != nil {
		return nil, mapError(ctx, err)
	}
	if src.AccessRevoked {
		return &invitationsmailv1.GetInvitationMailDataResponse{
			InvitationId: new(src.ID),
			Status:       invitationsmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_REVOKED.Enum(),
		}, nil
	}
	return &invitationsmailv1.GetInvitationMailDataResponse{
		InvitationId:   new(src.ID),
		Status:         invitationsmailv1.InvitationMailStatus_INVITATION_MAIL_STATUS_ACTIVE.Enum(),
		RecipientEmail: new(src.Email),
	}, nil
}

func mapError(ctx context.Context, err error) error {
	if errors.Is(err, svc.ErrNotFound) {
		return status.Error(codes.NotFound, "not_found")
	}
	return pgrpc.Errors{TimedOut: svc.ErrDependencyTimeout, Unavailable: svc.ErrDependencyUnavailable}.ReadError(ctx, err)
}
