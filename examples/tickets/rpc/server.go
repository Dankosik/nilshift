package ticketsrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/examples/tickets/rpc/gen/ticketsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/strict"
)

type ServerConfig struct {
	Server   service.Server
	TLS      peer.TLS
	TenantID string
	Audience string
	Peers    map[string]delegation.PeerPolicy
}

type handler struct {
	ticketsv1.UnimplementedTicketsServiceServer
	tenantID string
	tickets  svc.Service
}

func NewServer(ctx context.Context, cfg ServerConfig, trust *identity.Trust, tickets svc.Service) (*peer.Server, error) {
	if !strict.ValidUUID(cfg.TenantID) || tickets.Pool == nil || cfg.Server.TimeoutMillis <= svc.WriteReserve.Milliseconds() {
		return nil, errors.New("tickets RPC requires a tenant, database and sufficient write budget")
	}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{Audience: cfg.Audience, Peers: cfg.Peers})
	if err != nil {
		return nil, err
	}
	ready := func(ctx context.Context) bool {
		return trust.Ready(ctx) == nil && tickets.CheckAccess(ctx) == nil
	}
	if !ready(ctx) {
		return nil, errors.New("tickets RPC dependencies not ready")
	}
	return peer.NewTLSServer(cfg.Server, cfg.TLS, guard.AllowedPeers(), func(g *grpc.Server) {
		ticketsv1.RegisterTicketsServiceServer(g, &handler{tenantID: cfg.TenantID, tickets: tickets})
	}, peer.WithUnaryInterceptors(guard.UnaryServerInterceptor()), peer.WithReadiness(ready))
}

func (h *handler) Reassign(ctx context.Context, req *ticketsv1.ReassignRequest) (*ticketsv1.ReassignResponse, error) {
	caller, ok := delegation.Caller(ctx)
	if !ok || !caller.Access.HasScope(svc.ReassignScope) {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	actor, err := h.tickets.Authorize(ctx, h.tenantID, caller.Access.Issuer, caller.Access.Subject, svc.CanReassign)
	if err != nil {
		return nil, rpcError(ctx, err)
	}
	change, outcome, err := h.tickets.Reassign(ctx, actor, req.GetIdempotencyKey(), svc.Reassignment{
		TicketID: req.GetTicketId(), AssigneeID: req.GetAssigneeId(), ExpectedRevision: req.GetExpectedRevision(),
	}, &svc.Intermediary{Peer: caller.Peer, ClientID: caller.Access.ClientID})
	switch {
	case command.IsOutcomeUnknown(err):
		return failure(ticketsv1.ReassignFailure_REASSIGN_FAILURE_OUTCOME_UNKNOWN), nil
	case errors.Is(err, idempotency.ErrMismatch):
		return failure(ticketsv1.ReassignFailure_REASSIGN_FAILURE_IDEMPOTENCY_PAYLOAD_MISMATCH), nil
	case errors.Is(err, svc.ErrVersionConflict):
		return failure(ticketsv1.ReassignFailure_REASSIGN_FAILURE_VERSION_CONFLICT), nil
	case errors.Is(err, svc.ErrUnassigned):
		return failure(ticketsv1.ReassignFailure_REASSIGN_FAILURE_UNASSIGNED), nil
	case errors.Is(err, svc.ErrAssigneeUnchanged):
		return failure(ticketsv1.ReassignFailure_REASSIGN_FAILURE_ASSIGNEE_UNCHANGED), nil
	case err != nil:
		return nil, rpcError(ctx, err)
	}
	return &ticketsv1.ReassignResponse{Outcome: &ticketsv1.ReassignResponse_Change{Change: &ticketsv1.AssignmentChange{
		TicketId: change.TicketID, AssigneeId: change.AssigneeID, Revision: change.Revision,
		Replayed: outcome == idempotency.OutcomeReplayed || outcome == idempotency.OutcomeReplayedRace,
	}}}, nil
}

func failure(reason ticketsv1.ReassignFailure) *ticketsv1.ReassignResponse {
	return &ticketsv1.ReassignResponse{Outcome: &ticketsv1.ReassignResponse_Failure{Failure: reason}}
}

func rpcError(ctx context.Context, err error) error {
	kind, _ := postgres.Classify(ctx, err)
	switch {
	case errors.Is(err, svc.ErrForbidden):
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, svc.ErrInvalid):
		return status.Error(codes.InvalidArgument, "invalid_request")
	case errors.Is(err, svc.ErrNotFound):
		return status.Error(codes.NotFound, "not_found")
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	}
	peer.MarkUncommitted(ctx)
	switch {
	case kind == postgres.Timeout || errors.Is(err, svc.ErrDependencyTimeout):
		return status.Error(codes.DeadlineExceeded, "timeout")
	case kind == postgres.Unavailable || kind == postgres.Target || errors.Is(err, svc.ErrDependencyUnavailable) || errors.Is(err, postgres.ErrCommitAborted):
		return status.Error(codes.Unavailable, "unavailable")
	case kind == postgres.Canceled:
		return status.Error(codes.Canceled, "canceled")
	default:
		return status.Error(codes.Internal, "internal")
	}
}
