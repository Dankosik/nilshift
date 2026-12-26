package app

import (
	"net/http"
	"net/url"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/internal/platform/web"
)

func (s *server) GetTicket(w http.ResponseWriter, r *http.Request, id api.TicketID) {
	c, ok := s.current.RequireActor(w, r)
	if !ok {
		return
	}
	ticketID, err := positiveInt64(id)
	if err != nil || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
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
	if !ok {
		return
	}
	ticketID, err := positiveInt64(id)
	after, cursorErr := historyCursor(r.URL.RawQuery, params.AfterRevision)
	if err != nil || cursorErr != nil || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	page, err := s.service.AssignmentHistory(r.Context(), c.actor, ticketID, after)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, page)
}

func historyCursor(raw string, after *string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	query, err := url.ParseQuery(raw)
	if err != nil || len(query) != 1 || len(query["afterRevision"]) != 1 || after == nil {
		return 0, svc.ErrInvalid
	}
	return positiveInt64(*after)
}
