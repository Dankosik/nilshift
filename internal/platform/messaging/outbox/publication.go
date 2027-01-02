// Package outbox records transactional event-publication jobs in River and
// decodes or verifies publication references shared with relays.
package outbox

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/service/strict"
)

const (
	// Kind is the River job kind for transactional outbox publication jobs.
	Kind = "publish_event"
	// Queue is the River queue dedicated to outbox publication jobs.
	Queue = "publish"

	maxStreamNameBytes = 255
)

// ErrInvalid indicates an invalid stream name, malformed event envelope, or
// inconsistent publication reference.
var ErrInvalid = errors.New("publication_invalid")

// PublishEvent is the River job payload carrying a target JetStream stream,
// event ID, and serialized event.Envelope bytes.
type PublishEvent struct {
	Stream  string `json:"stream"`
	EventID string `json:"event_id"`
	Data    []byte `json:"data"`
}

// Kind returns Kind.
func (PublishEvent) Kind() string { return Kind }

// InsertOpts routes PublishEvent jobs to Queue.
func (PublishEvent) InsertOpts() river.InsertOpts { return river.InsertOpts{Queue: Queue} }

// PublicationRef identifies a committed outbox publication by event ID, River
// job ID, and SHA-256 envelope digest for relay verification.
type PublicationRef struct {
	EventID string
	JobID   int64
	Digest  [sha256.Size]byte
}

func publicationRef(id event.Identity, jobID int64) PublicationRef {
	return PublicationRef{
		EventID: id.ID,
		JobID:   jobID,
		Digest:  id.Digest,
	}
}

// Publication is an opened and validated outbox job ready for relay
// verification and publishing.
type Publication struct {
	event.Identity
	Stream  string
	Ref     PublicationRef
	Payload []byte
}

// ValidStream reports whether name is a clean JetStream stream token within
// 255 bytes containing no dots, wildcards, or path separators.
func ValidStream(name string) bool {
	return len(name) <= maxStreamNameBytes &&
		strict.CleanToken(name) &&
		!strings.ContainsAny(name, ".*>/\\")
}

// Open validates jobID, Stream, and envelope integrity (matching EventID),
// returning the decoded Publication.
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

// RecordTx validates stream and msg and inserts a PublishEvent River job inside
// the caller-owned transaction tx, returning its PublicationRef.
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

// ReadRef scans (event_id, job_id, sha256_digest) from row and validates the
// event UUIDv7, positive job ID, and 32-byte digest length.
func ReadRef(row pgx.Row) (PublicationRef, error) {
	if row == nil {
		return PublicationRef{}, ErrInvalid
	}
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
