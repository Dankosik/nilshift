package invitations

import (
	"context"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mailjob"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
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
	team    string
	limit   int64
	db      postgres.Operation
	policy  *web.ActorPolicy[string]
	enqueue func(context.Context, pgx.Tx, string) error
}

func Mount(pool *pgxpool.Pool, c Config, life *proc.Scope) (bearerapi.API, error) {
	enqueue, err := mailjob.Attach(life, pool, delivery)
	if err != nil {
		return bearerapi.API{}, err
	}
	observer := postgres.Observer{Pool: pool, Message: "invitations", MapError: databaseError}
	s := &server{team: c.TeamID, limit: c.MaxBytes, db: postgres.DefaultWriteBudget().Operation(observer), enqueue: enqueue}
	s.policy = identity.ActorPolicy([]string{"invitations.get", "invitations.create"}, s.authorize, pgproblem.WithFallback(nil))
	routes := web.Routes{Register: api.Register(s), Policies: map[string]web.RoutePolicy{api.OperationCreateInvitation: s.policy.Route()}}
	return bearerapi.API{Routes: []web.Routes{routes}, Checks: command.WithReceipts(observer, s.checks())}, nil
}

func delivery(id string, now time.Time) mailenqueue.Spec {
	return mailenqueue.Spec{
		DeliveryKey: "invitation:" + id, SourceKind: "invitation", SourceID: id,
		Template: mail.TemplateRef{Name: "invitation", Version: 1}, SendBy: now.Add(24 * time.Hour),
	}
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, p api.CreateInvitationParams) {
	httpcommand.RunJSON(s.policy, w, r, p.IdempotencyKey, s.limit, s.invite, func(w http.ResponseWriter, created api.Created) {
		web.JSON(w, http.StatusCreated, created)
	})
}
