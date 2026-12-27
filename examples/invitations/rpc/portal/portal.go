package portal

import (
	"net/http"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"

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
		ServiceName: "invitations-portal", StartupTimeout: 5 * time.Second, Scope: access.GetInvitation, Writes: access.Writes(),
		NewClient: invitationsv1.NewInvitationsServiceClient, Mount: mount,
	}
}

type server struct {
	target        *unary.Target[invitationsv1.InvitationsServiceClient]
	reads, writes *web.ActorPolicy[[]string]
	maxBytes      int64
}

func mount(mux *http.ServeMux, target *unary.Target[invitationsv1.InvitationsServiceClient], maxBytes int64) {
	s := server{target: target, maxBytes: min(maxBytes, 4096), reads: unary.Policy(access.GetInvitation), writes: unary.Policy(access.CreateInvitation, access.GetInvitation)}
	routes := api.ServerInterfaceWrapper{Handler: &s, ErrorHandlerFunc: web.BindingError}
	web.MustProtect(mux, routes.Register, map[string]web.RoutePolicy{
		api.OperationCreateInvitation: s.writes.Route(),
		api.OperationGetInvitation:    s.reads.Route(),
	})
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, p api.CreateInvitationParams) {
	scopes, key, ok := httpcommand.Begin(s.writes, w, r, p.IdempotencyKey)
	if !ok {
		return
	}
	var req api.CreateInvitationJSONRequestBody
	if !web.Decode(w, r, s.maxBytes, &req) {
		return
	}
	if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	reply, err := unary.Write(r.Context(), s.target, scopes, invitationsv1.InvitationsServiceClient.CreateInvitation, &invitationsv1.CreateInvitationRequest{IdempotencyKey: new(key), Email: req.Email})
	if err != nil {
		if unary.RPCStageCode(r.Context(), err) == codes.FailedPrecondition {
			web.IdempotencyPayloadMismatch(w)
			return
		}
		unary.WriteProblem(w, r, err)
		return
	}
	if !strict.ValidUUID(reply.GetId()) {
		web.OutcomeUnknown(w)
		return
	}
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
	reply, err := unary.Read(r.Context(), s.target, scopes, invitationsv1.InvitationsServiceClient.GetInvitation, &invitationsv1.GetInvitationRequest{Id: new(raw)})
	if err != nil {
		unary.WriteProblem(w, r, err)
		return
	}
	if reply.GetId() != raw || !strict.ValidBareEmail(reply.GetEmail()) {
		web.Problem(w, http.StatusBadGateway)
		return
	}
	web.JSON(w, http.StatusOK, api.Invitation{ID: reply.GetId(), Email: reply.GetEmail()})
}
