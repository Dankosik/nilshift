package outbox

import (
	"context"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/messaging/event"
)

// Route pairs a JetStream stream name with a typed event.Contract for
// transactional outbox recording and relay verification.
type Route[P proto.Message] struct {
	Stream   string
	Contract event.Contract[P]
}

// Valid reports whether r has both a valid stream name and a valid Contract.
func (r Route[P]) Valid() bool {
	return ValidStream(r.Stream) && r.Contract.Valid()
}

// RecordTx mints a new UUIDv7 event ID, encodes o and payload with r.Contract,
// and inserts the PublishEvent job into tx.
func (r Route[P]) RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], o event.Occurrence, payload P) (PublicationRef, error) {
	if !ValidStream(r.Stream) {
		return PublicationRef{}, ErrInvalid
	}
	msg, err := r.Contract.Encode(uuid.NewV7().String(), o, payload)
	if err != nil {
		return PublicationRef{}, err
	}
	return RecordTx(ctx, tx, client, r.Stream, msg)
}
