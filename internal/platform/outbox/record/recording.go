package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/telemetry/correlation"
)

type Recording struct {
	EventID       string
	JobID         int64
	BindingDigest [32]byte
}

func ScanRecording(row pgx.Row) (Recording, error) {
	var eventID string
	var jobID int64
	var digest []byte
	if err := row.Scan(&eventID, &jobID, &digest); err != nil {
		return Recording{}, err
	}
	return RestoreRecording(eventID, jobID, digest)
}

func RestoreRecording(eventID string, jobID int64, digest []byte) (Recording, error) {
	if len(digest) != sha256.Size {
		return Recording{}, ErrInvalid
	}
	return Recording{EventID: eventID, JobID: jobID, BindingDigest: [sha256.Size]byte(digest)}, nil
}

func (r Recording) Match(jobID int64, pub PublishEventV1) error {
	if jobID != r.JobID {
		return ErrInvalid
	}
	return r.matchPublication(pub)
}

func (r Recording) matchPublication(pub PublishEventV1) error {
	if r.JobID <= 0 || pub.EventID != r.EventID || pub.BindingDigest() != r.BindingDigest {
		return ErrInvalid
	}
	return nil
}

func (r Recording) Load(ctx context.Context, tx pgx.Tx) (PublishEventV1, error) {
	pub, err := r.load(ctx, tx)
	if err != nil {
		return PublishEventV1{}, err
	}
	if _, err := pub.Message(); err != nil {
		return PublishEventV1{}, err
	}
	return pub, nil
}

func (r Recording) LoadBound(ctx context.Context, tx pgx.Tx, binding event.Binding) (PublishEventV1, event.Identity, error) {
	pub, err := r.load(ctx, tx)
	if err != nil {
		return PublishEventV1{}, event.Identity{}, err
	}
	_, id, err := pub.BoundMessage(binding)
	if err != nil {
		return PublishEventV1{}, event.Identity{}, err
	}
	return pub, id, nil
}

func (r Recording) load(ctx context.Context, tx pgx.Tx) (PublishEventV1, error) {
	var kind, queue string
	var raw []byte
	err := tx.QueryRow(ctx, "SELECT kind, queue, args FROM app.river_job WHERE id=$1", r.JobID).Scan(&kind, &queue, &raw)
	if err != nil {
		return PublishEventV1{}, err
	}
	var pub PublishEventV1
	if kind != Kind || queue != Queue || json.Unmarshal(raw, &pub) != nil || r.matchPublication(pub) != nil {
		return PublishEventV1{}, ErrInvalid
	}
	return pub, nil
}

func Record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message) (Recording, error) {
	return record(ctx, tx, client, destination, msg, event.Parse)
}

func RecordBound(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message, binding event.Binding) (Recording, error) {
	return record(ctx, tx, client, destination, msg, binding.Parse)
}

func record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message, parse func(event.Message) (event.Identity, error)) (Recording, error) {
	if tx == nil || client == nil {
		return Recording{}, ErrInvalid
	}
	pub, err := newPublication(destination, msg, parse)
	if err != nil {
		return Recording{}, err
	}
	if pub.ApprovedTraceparent == "" {
		pub.ApprovedTraceparent = correlation.Traceparent(ctx)
	}
	result, err := client.InsertTx(ctx, tx, pub, nil)
	if err != nil {
		return Recording{}, err
	}
	return Recording{EventID: pub.EventID, JobID: result.Job.ID, BindingDigest: pub.BindingDigest()}, nil
}
