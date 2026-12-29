package outbox

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/service/strict"
)

const (
	Kind  = "publish_event"
	Queue = "publish"
)

var ErrInvalid = errors.New("publication_invalid")

type PublishEvent struct {
	Stream  string `json:"stream"`
	EventID string `json:"event_id"`
	Data    []byte `json:"data"`
}

func (PublishEvent) Kind() string                 { return Kind }
func (PublishEvent) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: Queue} }

type PublicationRef struct {
	EventID string
	JobID   int64
	Digest  [sha256.Size]byte
}

type Publication struct {
	event.Identity
	Stream  string
	Ref     PublicationRef
	Payload []byte
}

func ValidStream(name string) bool {
	if len(name) > 255 {
		return false
	}
	return name != "" && strict.CleanText(name) && !strings.ContainsAny(name, ".*>/\\") && !strings.ContainsFunc(name, unicode.IsSpace)
}

func (j PublishEvent) Open(jobID int64) (Publication, error) {
	id, data, err := event.Decode(j.Data)
	if err != nil || jobID <= 0 || id.ID != j.EventID || !ValidStream(j.Stream) {
		return Publication{}, ErrInvalid
	}
	return Publication{Identity: id, Stream: j.Stream, Ref: PublicationRef{EventID: id.ID, JobID: jobID, Digest: id.Digest}, Payload: data}, nil
}

func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], stream string, msg event.Message) (PublicationRef, error) {
	if tx == nil || client == nil || !ValidStream(stream) {
		return PublicationRef{}, ErrInvalid
	}
	id, err := event.Parse(msg)
	if err != nil {
		return PublicationRef{}, ErrInvalid
	}
	res, err := client.InsertTx(ctx, tx, PublishEvent{Stream: stream, EventID: id.ID, Data: msg.Data}, nil)
	if err != nil {
		return PublicationRef{}, err
	}
	return PublicationRef{EventID: id.ID, JobID: res.Job.ID, Digest: id.Digest}, nil
}

func ReadRef(row pgx.Row) (PublicationRef, error) {
	var ref PublicationRef
	var digest []byte
	if err := row.Scan(&ref.EventID, &ref.JobID, &digest); err != nil {
		return PublicationRef{}, err
	}
	if len(digest) != sha256.Size || ref.JobID <= 0 || !event.ValidID(ref.EventID) {
		return PublicationRef{}, ErrInvalid
	}
	ref.Digest = [sha256.Size]byte(digest)
	return ref, nil
}
