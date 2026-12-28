package app

import (
	"net/http"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/internal/platform/web"
)

func (s *server) GetTicket(w http.ResponseWriter, r *http.Request, id api.TicketID) {
	c, ok := s.current.RequireActor(w, r)
	if !ok {
		return
	}
	ticketID, err := positiveInt64(id)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if !web.RequirePathOnly(w, r) {
		return
	}
	ticket, err := s.service.GetTicket(r.Context(), c.actor, ticketID)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, ticket)
}

func (s *server) GetAssignmentHistory(w http.ResponseWriter, r *http.Request, id api.TicketID, params api.GetAssignmentHistoryParams) {
	c, ok := s.history.RequireActor(w, r)
	if !ok || !web.RequireQuery(w, r, "afterRevision") {
		return
	}
	ticketID, err := positiveInt64(id)
	var after int64
	if err == nil && params.AfterRevision != nil {
		after, err = positiveInt64(*params.AfterRevision)
	}
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	page, err := s.service.AssignmentHistory(r.Context(), c.actor, ticketID, after)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, page)
}
