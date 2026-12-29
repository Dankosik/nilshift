package pages

import (
	"context"
	"time"
	"uuid"

	"example.com/backend/internal/platform/cursor"
	"example.com/backend/internal/platform/pagination"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/ownerapi"
	"example.com/backend/tests/integration/booking/internal/svc"
)

const MaxTokenLength = 154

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

func (p Reservations) List(ctx context.Context, member svc.Staff, params ownerapi.ListReservationsParams) (ownerapi.ReservationPage, error) {
	list := pagination.List[svc.Reservation, uuid.UUID, Binding]{
		Codec: p.Cursors, DefaultSize: 20, MaxSize: 100, Lifetime: 15 * time.Minute,
		Position: func(row svc.Reservation) uuid.UUID { return row.ID },
	}
	request := pagination.Request{Size: params.PageSize, Token: params.PageToken}
	result, err := list.Read(ctx, For(member), request, func(ctx context.Context, after *uuid.UUID, limit int) ([]svc.Reservation, error) {
		return p.Store.ListReservations(ctx, member, after, limit)
	})
	if err != nil {
		return ownerapi.ReservationPage{}, err
	}
	page := ownerapi.ReservationPage{Items: make([]api.Reservation, len(result.Items)), NextPageToken: result.NextToken}
	for i, row := range result.Items {
		page.Items[i] = api.Reservation{ID: row.ID.String(), Room: row.Room}
	}
	return page, nil
}
