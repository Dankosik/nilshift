package invitationshttp

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerapi"
)

type Config struct {
	bearerapi.Config `yaml:",inline"`
	TeamID           string `yaml:"TeamID"`
}

func (c Config) Validate() error {
	if !strict.ValidUUID(c.TeamID) {
		return configerr.New("invitations").Field("TeamID", configerr.Invalid)
	}
	return nil
}

type server struct {
	service *invitations.Service
	limit   int64
	policy  *web.ActorPolicy[invitations.Member]
}

func Mount(pool *pgxpool.Pool, c Config, life *proc.Scope) (bearerapi.API, error) {
	service, err := invitations.Attach(life, pool, c.TeamID, c.TimeoutMillis)
	if err != nil {
		return bearerapi.API{}, err
	}
	authorize := func(ctx context.Context, access identity.Access) (invitations.Member, error) {
		return service.Member(ctx, invitations.Subject{Issuer: access.Issuer, Name: access.Subject})
	}
	policy := bearer.ActorPolicy([]string{"invitations.get", "invitations.create"}, authorize, pghttp.Problems(nil))
	s := &server{service: service, limit: c.MaxBytes, policy: policy}
	routes := web.Routes{Register: api.Register(s), Policies: map[string]web.RoutePolicy{api.OperationCreateInvitation: policy.Route()}}
	return bearerapi.API{Routes: []web.Routes{routes}, Checks: invitations.Checks(pool)}, nil
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, _ api.CreateInvitationParams) {
	pghttp.JSON(w, r, s.policy, s.limit, s.create)
}

func (s *server) create(ctx context.Context, member invitations.Member, key string, body api.CreateInvitationRequest) (command.Result[invitations.Created], error) {
	var invite invitations.Invite
	if body.Email != nil {
		invite.Email = *body.Email
	}
	result, err := s.service.Create(ctx, member, key, invite)
	if errors.Is(err, invitations.ErrInvalidEmail) {
		return command.Result[invitations.Created]{}, web.StatusError(http.StatusBadRequest)
	}
	return result, err
}
