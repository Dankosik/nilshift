package invitationsrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/pgrpc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
)

type ServerConfig struct {
	Server   service.Server
	TLS      peer.TLS
	TeamID   string
	Audience string
	Peers    map[string]delegation.PeerPolicy
}

type Handler struct {
	invitationsv1.UnimplementedInvitationsServiceServer
	teamID string
	inv    svc.Invitations
}

func NewHandler(teamID string, inv svc.Invitations) (*Handler, error) {
	if !strict.ValidUUID(teamID) || inv.DB == nil {
		return nil, errors.New("invitations RPC requires a canonical team ID and database")
	}
	return &Handler{teamID: teamID, inv: inv}, nil
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, opened *svc.OpenedInvitations) (*peer.Server, error) {
	if err := svc.Writes().ValidateTimeout(cfg.Server.TimeoutMillis); err != nil {
		return nil, err
	}
	handler, err := NewHandler(cfg.TeamID, opened.Service())
	if err != nil {
		return nil, err
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: cfg.Audience,
		Peers:    cfg.Peers,
		Scopes: map[string][]string{
			invitationsv1.InvitationsService_CreateInvitation_FullMethodName: svc.CreateInvitation.RequiredScopes(),
			invitationsv1.InvitationsService_GetInvitation_FullMethodName:    svc.GetInvitation.RequiredScopes(),
		},
	})
	if err != nil {
		return nil, err
	}
	if err := guard.Ready(ctx); err != nil {
		return nil, err
	}
	if err := opened.CheckStartup(ctx); err != nil {
		return nil, err
	}
	return peer.NewTLSServer(cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(func(ctx context.Context) bool {
		return guard.Ready(ctx) == nil && opened.Ready(ctx)
	}))
}

func (h *Handler) authorize(ctx context.Context, action svc.Action) (svc.Actor, error) {
	write := action != svc.GetInvitation
	if h == nil || !strict.ValidUUID(h.teamID) || h.inv.DB == nil {
		if write {
			peer.MarkUncommitted(ctx)
		}
		return svc.Actor{}, status.Error(codes.Unavailable, "unavailable")
	}
	d, ok := delegation.Caller(ctx)
	if !ok {
		if write {
			peer.MarkUncommitted(ctx)
		}
		return svc.Actor{}, status.Error(codes.Internal, "internal")
	}
	caller := svc.Caller{
		Kind:       svc.Delegated,
		TeamID:     h.teamID,
		Access:     d.Access,
		Peer:       d.Peer,
		PeerAction: action,
	}
	actor, err := h.inv.AuthorizeCaller(ctx, caller, action)
	if err != nil {
		if write {
			return svc.Actor{}, rpcError(ctx, err)
		}
		if errors.Is(err, svc.ErrForbidden) {
			return svc.Actor{}, status.Error(codes.PermissionDenied, "forbidden")
		}
		svc.RecordSourceError(ctx, err)
		return svc.Actor{}, rpcErrors.ReadError(ctx, err)
	}
	return actor, nil
}

func (h *Handler) CreateInvitation(ctx context.Context, req *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	actor, err := h.authorize(ctx, svc.CreateInvitation)
	if err != nil {
		return nil, err
	}
	key := req.GetIdempotencyKey()
	email := req.GetEmail()
	if !strict.ValidUUID(key) || !strict.ValidBareEmail(email) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	created, _, err := h.inv.Create(ctx, actor, key, email)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	return &invitationsv1.CreateInvitationResponse{Id: new(created.ID)}, nil
}

func (h *Handler) GetInvitation(ctx context.Context, req *invitationsv1.GetInvitationRequest) (*invitationsv1.GetInvitationResponse, error) {
	actor, err := h.authorize(ctx, svc.GetInvitation)
	if err != nil {
		return nil, err
	}
	id := req.GetId()
	if !strict.ValidUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "invalid_request")
	}
	invitation, err := h.inv.Get(ctx, actor, id)
	if errors.Is(err, svc.ErrForbidden) || errors.Is(err, svc.ErrNotFound) {
		return nil, status.Error(codes.NotFound, "not_found")
	}
	if err != nil {
		svc.RecordSourceError(ctx, err)
		return nil, rpcErrors.ReadError(ctx, err)
	}
	return &invitationsv1.GetInvitationResponse{Id: new(invitation.ID), Email: new(invitation.Email)}, nil
}

var rpcErrors = pgrpc.Errors{TimedOut: svc.ErrDependencyTimeout, Unavailable: svc.ErrDependencyUnavailable}

func rpcError(ctx context.Context, err error) error {
	switch {
	case command.IsOutcomeUnknown(err):
		return pgrpc.OutcomeUnknown()
	case errors.Is(err, idempotency.ErrMismatch):
		return status.Error(codes.FailedPrecondition, "idempotency_payload_mismatch")
	case errors.Is(err, svc.ErrForbidden):
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrNotFound):
		return status.Error(codes.NotFound, "not_found")
	}
	svc.RecordSourceError(ctx, err)
	return rpcErrors.TransactionError(ctx, err)
}
