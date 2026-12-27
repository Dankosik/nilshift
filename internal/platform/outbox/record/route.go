package outbox

import (
	"context"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/event"
)

type Route[P proto.Message] struct {
	Stream   string
	Contract event.Contract[P]
}

func (r Route[P]) Valid() bool {
	return ValidStream(r.Stream) && r.Contract.Valid()
}

func (r Route[P]) RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], o event.Occurrence, payload P) (PublicationRef, error) {
	msg, err := r.Contract.Encode(uuid.NewV7().String(), o, payload)
	if err != nil {
		return PublicationRef{}, err
	}
	return RecordTx(ctx, tx, client, r.Stream, msg)
}
