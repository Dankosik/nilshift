package estimatehttp

import (
	"context"
	"net/http"

	"example.com/backend/estimatehttp/internal/manage"
	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/web"
)

type management struct {
	server         *server
	revise, revoke *web.ActorPolicy[estimates.Employee]
}

func (s *server) routes(review web.Routes) []web.Routes {
	h := &management{server: s, revise: policy("estimates.manage"), revoke: policy("estimates.manage")}
	changes := web.Routes{Register: manage.Register(h), Policies: map[string]web.RoutePolicy{
		manage.OperationRevise: h.revise.Route(),
		manage.OperationRevoke: h.revoke.Route(),
	}}
	return []web.Routes{review, changes}
}

func (m *management) Revoke(w http.ResponseWriter, r *http.Request, _ manage.RevokeParams) {
	pghttp.JSON(w, r, m.revoke, m.server.limit, m.server.service.Revoke)
}

func (m *management) Revise(w http.ResponseWriter, r *http.Request, _ manage.ReviseParams) {
	pghttp.JSON(w, r, m.revise, m.server.limit, func(ctx context.Context, actor estimates.Employee, key string, input manage.ReviseJSONBody) (command.Result[estimates.Revision], error) {
		if input.AmountMinor == nil {
			return command.Result[estimates.Revision]{}, command.ErrInvalid
		}
		return m.server.service.Revise(ctx, actor, key, estimates.Revision{
			EstimateID: input.EstimateID, Revision: input.Revision, AmountMinor: *input.AmountMinor,
		})
	})
}
