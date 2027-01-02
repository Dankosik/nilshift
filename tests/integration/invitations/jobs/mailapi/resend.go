package mailapi

import (
	"context"
	"net/http"
	"uuid"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/tests/integration/invitations/internal/app"
	"example.com/backend/tests/integration/invitations/internal/handler"
	"example.com/backend/tests/integration/invitations/internal/svc"
	"example.com/backend/tests/integration/invitations/jobs/internal/api"
	"example.com/backend/tests/integration/invitations/jobs/producer"
)

func Mount() bearerapi.Mount[app.Config] {
	return app.MountWithMail(producer.Attach, registerResend)
}

func registerResend(service *handler.ServiceContext) web.Routes {
	policy := handler.Policy(service, svc.ResendInvitation)
	return web.Routes{Register: api.Register(server{service, policy}), Policies: map[string]web.RoutePolicy{
		api.OperationResendInvitation: policy.Route(),
	}}
}

type server struct {
	service *handler.ServiceContext
	policy  *web.ActorPolicy[svc.Actor]
}

func (s server) ResendInvitation(w http.ResponseWriter, r *http.Request, id uuid.UUID, _ api.ResendInvitationParams) {
	httpcommand.RunNoBody(w, r, s.policy, func(ctx context.Context, actor svc.Actor, key string) (svc.ResendAccepted, error) {
		rawID := r.PathValue("id")
		if id == uuid.Nil() || id.String() != rawID {
			return svc.ResendAccepted{}, web.StatusError(http.StatusBadRequest)
		}
		accepted, err := s.service.Resend(ctx, actor, key, svc.ResendRequest{InvitationID: rawID})
		return accepted.Body(), err
	}, func(w http.ResponseWriter, accepted svc.ResendAccepted) {
		w.Header().Set("Location", "/v1/invitations/"+accepted.InvitationID)
		web.JSON(w, svc.ResendStatus, accepted)
	})
}
