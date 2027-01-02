package estimatehttp

import (
	"net/http"

	"example.com/backend/estimatehttp/internal/history"
	"example.com/backend/estimates"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/web"
)

type approvalHistory struct {
	service estimates.Service
	read    *web.ActorPolicy[estimates.Employee]
}

func (s *server) routes(review web.Routes) []web.Routes {
	h := &approvalHistory{service: s.service, read: policy("estimates.history")}
	original := web.Routes{Register: history.Register(h), Policies: map[string]web.RoutePolicy{
		history.OperationApprovalByKey: h.read.Route(),
	}}
	return []web.Routes{review, s.changes(), original}
}

func (h *approvalHistory) ApprovalByKey(w http.ResponseWriter, r *http.Request, _ history.ApprovalByKeyParams) {
	httpcommand.RunNoBody(w, r, h.read, h.service.ApprovalByKey, func(w http.ResponseWriter, saved estimates.SavedApproval) {
		web.JSON(w, http.StatusOK, saved)
	})
}
