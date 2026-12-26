package svc

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/tickets/internal/api"
	"example.com/backend/internal/platform/service/budget"
)

const historyPageSize = 50

const currentTicketSQL = `
	SELECT t.assignee_id, t.revision
	FROM app.ticket_members m
	LEFT JOIN app.tickets t ON t.tenant_id=m.tenant_id AND t.ticket_id=$3
	WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.active AND m.can_view`

const assignmentHistorySQL = `
	SELECT t.ticket_id IS NOT NULL, h.revision, h.actor_id, h.previous_assignee_id, h.new_assignee_id,
	       h.intermediary_peer, h.intermediary_client_id, h.recorded_at
	FROM app.ticket_members m
	LEFT JOIN app.tickets t ON t.tenant_id=m.tenant_id AND t.ticket_id=$3
	LEFT JOIN LATERAL (
		SELECT revision, actor_id, previous_assignee_id, new_assignee_id,
		       intermediary_peer, intermediary_client_id, recorded_at
		FROM app.ticket_assignment_change
		WHERE tenant_id=t.tenant_id AND ticket_id=t.ticket_id AND revision>$4
		ORDER BY revision LIMIT $5
	) h ON true
	WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.active AND m.can_view_history
	ORDER BY h.revision`

func (s Service) GetTicket(parent context.Context, actor Actor, ticketID int64) (api.CurrentTicket, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db().Read(ctx, "ticket", func(conn *pgx.Conn) (api.CurrentTicket, error) {
		var ticket api.CurrentTicket
		var revision *int64
		err := conn.QueryRow(ctx, currentTicketSQL, actor.TenantID, actor.UserID, ticketID).Scan(&ticket.AssigneeID, &revision)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ticket, ErrForbidden
		case err != nil:
			return ticket, err
		case revision == nil:
			return ticket, ErrNotFound
		}
		ticket.TicketID = strconv.FormatInt(ticketID, 10)
		ticket.Revision = strconv.FormatInt(*revision, 10)
		return ticket, nil
	})
}

func (s Service) AssignmentHistory(parent context.Context, actor Actor, ticketID, after int64) (api.AssignmentHistory, error) {
	ctx, cancel := budget.OperationContext(parent, readTimeout)
	defer cancel()
	return s.db().Read(ctx, "history", func(conn *pgx.Conn) (api.AssignmentHistory, error) {
		var page api.AssignmentHistory
		rows, err := conn.Query(ctx, assignmentHistorySQL, actor.TenantID, actor.UserID, ticketID, after, historyPageSize+1)
		if err != nil {
			return page, err
		}
		defer rows.Close()
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				return page, err
			}
			return page, ErrForbidden
		}
		for {
			var exists bool
			var revision *int64
			var author, previous, next, peer, client *string
			var recorded *time.Time
			if err := rows.Scan(&exists, &revision, &author, &previous, &next, &peer, &client, &recorded); err != nil {
				return page, err
			}
			if !exists {
				return page, ErrNotFound
			}
			if revision != nil {
				change := api.AssignmentChange{
					Revision: strconv.FormatInt(*revision, 10), ActorID: *author,
					PreviousAssigneeID: *previous, NewAssigneeID: *next, RecordedAt: *recorded,
				}
				if peer != nil {
					change.Intermediary = &api.Intermediary{Peer: *peer, ClientID: *client}
				}
				page.Changes = append(page.Changes, change)
			}
			if !rows.Next() {
				break
			}
		}
		if len(page.Changes) > historyPageSize {
			page.Changes = page.Changes[:historyPageSize]
			page.NextAfterRevision = &page.Changes[historyPageSize-1].Revision
		}
		return page, rows.Err()
	})
}
