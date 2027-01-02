package pages

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"example.com/backend/internal/platform/pagination"
	"example.com/backend/internal/platform/pagination/cursor"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/handler"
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

func NewReservations(store svc.Reservations, codec *cursor.Codec[uuid.UUID, Binding]) (handler.List, error) {
	list := pagination.List[svc.Reservation, uuid.UUID, Binding]{
		Codec: codec, DefaultSize: 20, MaxSize: 100, Lifetime: 15 * time.Minute,
		Position: func(row svc.Reservation) uuid.UUID { return row.ID },
	}
	read, err := list.Reader(For, store.ListReservations)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, member svc.Staff, params ownerapi.ListReservationsParams) (ownerapi.ReservationPage, error) {
		result, err := read(ctx, member, pagination.Request{Size: params.PageSize, Token: params.PageToken})
		switch {
		case errors.Is(err, pagination.ErrRequest):
			return ownerapi.ReservationPage{}, web.StatusError(http.StatusBadRequest)
		case errors.Is(err, cursor.ErrInvalid):
			return ownerapi.ReservationPage{}, web.ErrInvalidCursor
		case err != nil:
			return ownerapi.ReservationPage{}, err
		}
		page := ownerapi.ReservationPage{Items: make([]api.Reservation, len(result.Items)), NextPageToken: result.NextToken}
		for i, row := range result.Items {
			page.Items[i] = api.Reservation{ID: row.ID.String(), Room: row.Room}
		}
		return page, nil
	}, nil
}
