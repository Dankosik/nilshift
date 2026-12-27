package mailserver

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/pgpeer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/strict"
)

type Handler struct {
	invitationsmailv1.UnimplementedInvitationsMailServiceServer
	inv svc.Invitations
}

func Options() pgpeer.Options {
	return pgpeer.Options{
		Name: "invitations", Open: postgres.NewReaderPool,
		Preflight: func(ctx context.Context, pool *pgxpool.Pool) error {
			return postgres.CheckReaderAccess(ctx, pool, "invitation_mail_source")
		},
		Methods: []string{
			invitationsmailv1.InvitationsMailService_GetInvitationMailData_FullMethodName,
			health.Health_Check_FullMethodName,
		},
	}
}

func CheckAccess(ctx context.Context, pool *pgxpool.Pool) error {
	return (svc.Invitations{DB: pool}).CheckMailSource(ctx)
}

func Register(g *grpc.Server, pool *pgxpool.Pool) {
	invitationsmailv1.RegisterInvitationsMailServiceServer(g, &Handler{inv: svc.Invitations{DB: pool}})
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
		return nil, mapError(err)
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

func mapError(err error) error {
	switch {
	case errors.Is(err, svc.ErrNotFound):
		return status.Error(codes.NotFound, "not_found")
	case errors.Is(err, svc.ErrDependencyTimeout):
		return status.Error(codes.DeadlineExceeded, "timeout")
	case errors.Is(err, svc.ErrDependencyUnavailable):
		return status.Error(codes.Unavailable, "dependency_unavailable")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "canceled")
	default:
		return status.Error(codes.Internal, "internal")
	}
}
