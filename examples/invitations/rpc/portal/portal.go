package portal

import (
	"context"
	"net/http"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/internal/access"
	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	delegatedportal "example.com/backend/internal/platform/delegation/portal"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
)

func Profile() delegatedportal.Portal[invitationsv1.InvitationsServiceClient] {
	return delegatedportal.Portal[invitationsv1.InvitationsServiceClient]{
		ServiceName: "invitations-portal", StartupTimeout: 5 * time.Second, Writes: access.Writes(),
		NewClient: invitationsv1.NewInvitationsServiceClient, Routes: routes,
	}
}

type server struct {
	target        *unary.Target[invitationsv1.InvitationsServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func routes(target *unary.Target[invitationsv1.InvitationsServiceClient], maxBytes int64) (func(web.RegisterRoute), map[string]web.RoutePolicy) {
	s := server{
		target: target, maxBytes: min(maxBytes, 4096),
		reads: unary.Policy(access.GetInvitation),
		writes: unary.Rejections{
			FailedPrecondition: web.IdempotencyPayloadMismatch,
		}.Policy(access.CreateInvitation, access.GetInvitation),
	}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	return routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateInvitation: s.writes.Route(),
		api.OperationGetInvitation:    s.reads.Route(),
	}
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, p api.CreateInvitationParams) {
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.maxBytes, s.create, writeCreated)
}

func (s *server) create(ctx context.Context, scopes []string, key string, req api.CreateInvitationJSONRequestBody) (*invitationsv1.CreateInvitationResponse, error) {
	if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
		return nil, web.StatusError(http.StatusBadRequest)
	}
	return unary.Write(ctx, s.target, scopes, invitationsv1.InvitationsServiceClient.CreateInvitation,
		&invitationsv1.CreateInvitationRequest{IdempotencyKey: new(key), Email: req.Email},
		func(reply *invitationsv1.CreateInvitationResponse) bool { return strict.ValidUUID(reply.GetId()) })
}

func writeCreated(w http.ResponseWriter, reply *invitationsv1.CreateInvitationResponse) {
	w.Header().Set("Location", "/v1/invitations/"+reply.GetId())
	web.JSON(w, http.StatusCreated, api.Created{ID: reply.GetId()})
}

func (s *server) GetInvitation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	scopes, ok := s.reads.RequireActor(w, r)
	if !ok || !web.RequirePathOnly(w, r) {
		return
	}
	raw := r.PathValue("id")
	if id == uuid.Nil() || id.String() != raw {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Read(r.Context(), s.target, scopes, invitationsv1.InvitationsServiceClient.GetInvitation,
		&invitationsv1.GetInvitationRequest{Id: new(raw)},
		func(reply *invitationsv1.GetInvitationResponse) bool {
			return reply.GetId() == raw && strict.ValidBareEmail(reply.GetEmail())
		})
	if err != nil {
		s.reads.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Invitation{ID: reply.GetId(), Email: reply.GetEmail()})
}
