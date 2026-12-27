package pages

import (
	"context"
	"errors"
	"time"
	"uuid"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/ownerapi"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/cursor"
)

const maxTokenLength = 154

type Binding struct {
	Operation string    `json:"operation"`
	Order     string    `json:"order"`
	Account   uuid.UUID `json:"account"`
	Office    string    `json:"office"`
}

func For(member svc.Staff) Binding {
	return Binding{
		Operation: ownerapi.OperationListReservations,
		Order:     "reservation_id:asc:v1",
		Account:   member.ID,
		Office:    member.Office,
	}
}

type Reservations struct {
	Store   svc.Reservations
	Cursors *cursor.Codec[uuid.UUID, Binding]
}

func (p Reservations) List(ctx context.Context, member svc.Staff, size int, token string) (ownerapi.ReservationPage, error) {
	binding := For(member)
	var after *uuid.UUID
	if token != "" {
		if len(token) > maxTokenLength {
			return ownerapi.ReservationPage{}, handler.ErrInvalidCursor
		}
		id, err := p.Cursors.Open(token, binding)
		if errors.Is(err, cursor.ErrInvalid) {
			return ownerapi.ReservationPage{}, handler.ErrInvalidCursor
		}
		if err != nil {
			return ownerapi.ReservationPage{}, err
		}
		after = &id
	}
	rows, err := p.Store.ListReservations(ctx, member, after, size+1)
	if err != nil {
		return ownerapi.ReservationPage{}, err
	}
	var page ownerapi.ReservationPage
	if len(rows) > size {
		rows = rows[:size]
		next, err := p.Cursors.Issue(rows[size-1].ID, binding, time.Now().Add(15*time.Minute))
		if err != nil || len(next) > maxTokenLength {
			return ownerapi.ReservationPage{}, cursor.ErrIssue
		}
		page.NextPageToken = &next
	}
	page.Items = make([]api.Reservation, len(rows))
	for i, row := range rows {
		page.Items[i] = api.Reservation{ID: row.ID.String(), Room: row.Room}
	}
	return page, nil
}
