package host_test

import (
	"context"
	"errors"
	"net/http"
	"testing"

	khttp "github.com/go-kratos/kratos/v3/transport/http"

	"example.com/backend/examples/invitations"
	compactapi "example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/invitations/internal/api"
	"example.com/backend/tests/integration/invitations/internal/handler"
	"example.com/backend/tests/integration/invitations/internal/svc"
)

func registerCompact(s *khttp.Server, product *invitations.Service) {
	policy := bearer.ActorPolicy([]string{"invitations.get", "invitations.create"},
		func(ctx context.Context, access identity.Access) (invitations.Member, error) {
			return product.Member(ctx, invitations.Subject{Issuer: access.Issuer, Name: access.Subject})
		}, pghttp.Problems(nil))
	s.Route(path).POST("", func(c khttp.Context) error {
		httpcommand.RunJSON(c.Response(), c.Request(), policy, bodyLimit,
			func(ctx context.Context, member invitations.Member, key string, req compactapi.CreateInvitationRequest) (command.Result[invitations.Created], error) {
				if req.Email == nil {
					return command.Result[invitations.Created]{}, web.StatusError(http.StatusBadRequest)
				}
				result, err := product.Create(ctx, member, key, invitations.Invite{Email: *req.Email})
				if errors.Is(err, invitations.ErrInvalidEmail) {
					err = web.StatusError(http.StatusBadRequest)
				}
				return result, err
			}, pghttp.WriteJSON[invitations.Created])
		return nil
	}, policy.Route().Protect)
	s.Handle(path, allow("POST"))
}

func registerFull(t *testing.T, s *khttp.Server, team string, product svc.Invitations) {
	t.Helper()
	service, err := handler.NewServiceContext(bodyLimit, team, product)
	check(t, err)
	create := handler.Policy(service, svc.CreateInvitation)
	read := handler.Policy(service, svc.GetInvitation)
	resend := handler.Policy(service, svc.ResendInvitation)
	root := s.Route(path)
	root.POST("", func(c khttp.Context) error {
		httpcommand.RunJSON(c.Response(), c.Request(), create, bodyLimit,
			func(ctx context.Context, actor svc.Actor, key string, req api.CreateInvitationRequest) (svc.Created, error) {
				if req.Email == nil {
					return svc.Created{}, web.StatusError(http.StatusBadRequest)
				}
				created, _, err := product.Create(ctx, actor, key, svc.Invite{Email: *req.Email})
				return created, err
			}, func(w http.ResponseWriter, created svc.Created) {
				w.Header().Set("Location", path+"/"+created.ID)
				web.JSON(w, http.StatusCreated, api.Created{ID: created.ID})
			})
		return nil
	}, create.Route().Protect)
	get := func(c khttp.Context) error {
		w, r := c.Response(), c.Request()
		actor, ok := read.RequireActor(w, r)
		if !ok || !web.RequirePathOnly(w, r) {
			return nil
		}
		id := c.Vars().Get("id")
		if !strict.ValidUUID(id) {
			web.Problem(w, http.StatusBadRequest)
			return nil
		}
		card, err := product.Get(r.Context(), actor, id)
		if errors.Is(err, svc.ErrForbidden) {
			err = svc.ErrNotFound
		}
		if err != nil {
			read.Problem(r.Context(), w, err)
			return nil
		}
		web.JSON(w, http.StatusOK, api.Invitation{ID: card.ID, Email: card.Email})
		return nil
	}
	root.GET("/{id}", get, read.Route().Protect)
	root.HEAD("/{id}", get, read.Route().Protect)
	root.POST("/{id}/resends", func(c khttp.Context) error {
		httpcommand.RunNoBody(c.Response(), c.Request(), resend,
			func(ctx context.Context, actor svc.Actor, key string) (svc.ResendAccepted, error) {
				id := c.Vars().Get("id")
				if !strict.ValidUUID(id) {
					return svc.ResendAccepted{}, web.StatusError(http.StatusBadRequest)
				}
				result, err := product.Resend(ctx, actor, key, svc.ResendRequest{InvitationID: id})
				return result.Body(), err
			}, func(w http.ResponseWriter, accepted svc.ResendAccepted) {
				w.Header().Set("Location", path+"/"+accepted.InvitationID)
				web.JSON(w, http.StatusAccepted, accepted)
			})
		return nil
	}, resend.Route().Protect)
	s.Handle(path, allow("POST"))
	s.Handle(path+"/{id}", allow("GET, HEAD"))
	s.Handle(path+"/{id}/resends", allow("POST"))
}

func allow(methods string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Allow", methods)
		web.Problem(w, http.StatusMethodNotAllowed)
	})
}
