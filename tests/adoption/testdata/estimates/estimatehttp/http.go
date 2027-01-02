package estimatehttp

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"example.com/backend/estimatehttp/internal/api"
	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/web"
)

type server struct {
	service          estimates.Service
	limit            int64
	approve, current *web.ActorPolicy[estimates.Employee]
}

func Routes(s estimates.Service, limit int64) (http.Handler, error) {
	h := &server{service: s, limit: limit, approve: policy("estimates.approve"), current: policy("estimates.get")}
	review := web.Routes{Register: api.Register(h), Policies: map[string]web.RoutePolicy{
		api.OperationApprove: h.approve.Route(),
		api.OperationCurrent: h.current.Route(),
	}}
	mux, err := web.Protect(checkScopes, h.routes(review)...)
	if err != nil {
		return nil, err
	}
	return authenticate(mux), nil
}

func policy(scope string) *web.ActorPolicy[estimates.Employee] {
	return &web.ActorPolicy[estimates.Employee]{
		Scopes: []string{scope}, Authorize: employee,
		Problem: pghttp.Problems(func(w http.ResponseWriter, err error) {
			switch {
			case errors.Is(err, estimates.ErrRevision):
				web.VersionConflict(w)
			case errors.Is(err, command.ErrInvalid):
				web.Problem(w, http.StatusBadRequest)
			default:
				web.Error(w, err)
			}
		}),
	}
}

func (s *server) Approve(w http.ResponseWriter, r *http.Request, _ api.ApproveParams) {
	httpcommand.RunJSON(w, r, s.approve, s.limit, s.service.Approve, func(w http.ResponseWriter, c estimates.Confirmation) {
		w.Header().Set("Idempotency-Replayed", strconv.FormatBool(c.Replayed))
		web.JSON(w, http.StatusCreated, c)
	})
}

func (s *server) Current(w http.ResponseWriter, r *http.Request, id string) {
	actor, ok := s.current.RequireActor(w, r)
	if !ok || !web.RequirePathOnly(w, r) {
		return
	}
	card, err := s.service.Current(r.Context(), actor, id)
	if err != nil {
		s.current.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, card)
}

func employee(ctx context.Context) (estimates.Employee, error) {
	grant, ok := ctx.Value(accessKey{}).(access)
	if !ok || !grant.actor.Valid() {
		return estimates.Employee{}, command.ErrDenied
	}
	return grant.actor, nil
}
