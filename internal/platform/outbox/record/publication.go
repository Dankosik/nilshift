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

func publicationRef(id event.Identity, jobID int64) PublicationRef {
	return PublicationRef{EventID: id.ID, JobID: jobID, Digest: id.Digest}
}

type Publication struct {
	event.Identity
	Stream  string
	Ref     PublicationRef
	Payload []byte
}

func ValidStream(name string) bool {
	return name != "" && len(name) <= 255 && strict.CleanText(name) &&
		!strings.ContainsAny(name, ".*>/\\") && !strings.ContainsFunc(name, unicode.IsSpace)
}

func (j PublishEvent) Open(jobID int64) (Publication, error) {
	if jobID <= 0 || !ValidStream(j.Stream) {
		return Publication{}, ErrInvalid
	}
	id, payload, err := event.Decode(j.Data)
	if err != nil || id.ID != j.EventID {
		return Publication{}, ErrInvalid
	}
	return Publication{
		Identity: id,
		Stream:   j.Stream,
		Ref:      publicationRef(id, jobID),
		Payload:  payload,
	}, nil
}

func RecordTx(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], stream string, msg event.Message) (PublicationRef, error) {
	if tx == nil || client == nil || !ValidStream(stream) {
		return PublicationRef{}, ErrInvalid
	}
	id, err := event.Parse(msg)
	if err != nil {
		return PublicationRef{}, ErrInvalid
	}
	job := PublishEvent{Stream: stream, EventID: id.ID, Data: msg.Data}
	res, err := client.InsertTx(ctx, tx, job, nil)
	if err != nil {
		return PublicationRef{}, err
	}
	return publicationRef(id, res.Job.ID), nil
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
