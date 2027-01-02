package relay

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/telemetry/correlation"
)

const (
	publishTimeout         = 3 * time.Second
	publishSpanScope       = "messaging"
	publishSpanName        = "outbox.publish"
	publicationMetadataKey = "publication"
)

var errConfiguration = errors.New("publication_worker_incomplete")

// Verify validates an opened outbox.Publication before relay. Returning
// outbox.ErrInvalid, event.ErrInvalid, event.ErrUnsupported, or pgx.ErrNoRows
// cancels the River job; other errors trigger River retry.
type Verify func(context.Context, *pgxpool.Pool, outbox.Publication) error

// Worker relays River outbox.PublishEvent jobs to JetStream with Nats-Msg-Id
// deduplication and W3C traceparent propagation.
type Worker struct {
	river.WorkerDefaults[outbox.PublishEvent]
	Pool    *pgxpool.Pool
	Verify  Verify
	Publish func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error)
}

type confirmation struct {
	Stream    string `json:"stream"`
	Sequence  uint64 `json:"sequence"`
	Duplicate bool   `json:"duplicate"`
}

// ValidateWorker verifies that Pool, Verify, and Publish are all non-nil.
func (w *Worker) ValidateWorker() error {
	if w == nil || w.Publish == nil || w.Verify == nil || w.Pool == nil {
		return errConfiguration
	}
	return nil
}

// Work verifies job's queue, envelope, and product binding, publishes to
// JetStream under a 3-second timeout with Nats-Msg-Id set to EventID, and
// records the confirmed stream sequence in River job metadata.
func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEvent]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if job.Queue != outbox.Queue {
		return river.JobCancel(ErrMismatch)
	}
	pub, err := job.Args.Open(job.ID)
	if err != nil {
		return river.JobCancel(ErrMismatch)
	}
	if err := w.Verify(ctx, w.Pool, pub); err != nil {
		return verificationError(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ack, err := w.send(ctx, pub.Subject, job.Args)
	if err != nil {
		return err
	}
	return river.MetadataSet(ctx, publicationMetadataKey, confirmation{
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}

func (w *Worker) send(ctx context.Context, subject string, args outbox.PublishEvent) (*js.PubAck, error) {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	ctx, span := otel.Tracer(publishSpanScope).Start(ctx, publishSpanName)
	defer span.End()

	msg := nats.NewMsg(subject)
	msg.Data = args.Data
	msg.Header.Set(js.MsgIDHeader, args.EventID)
	if parent := correlation.Traceparent(ctx); parent != "" {
		msg.Header.Set("traceparent", parent)
	}

	ack, err := w.Publish(ctx, args.Stream, msg)
	if err != nil || ack == nil || ack.Stream != args.Stream || ack.Sequence == 0 {
		reason := publishError(err)
		span.SetStatus(codes.Error, reason.JobReason())
		return nil, reason
	}
	return ack, nil
}
