package relay

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var errConfiguration = errors.New("publication_worker_incomplete")

type RecordingVerifier func(ctx context.Context, pool *pgxpool.Pool, jobID int64, publication outbox.PublishEventV1) error

type Policy struct {
	binding event.Binding
	stream  string
	verify  RecordingVerifier
}

func BoundEnvelope(binding event.Binding, stream string) Policy {
	return Policy{binding: binding, stream: stream}
}

func VerifyRecordedPublication(verify RecordingVerifier) Policy {
	return Policy{verify: verify}
}

func (p Policy) valid() bool {
	return p.verify != nil || p.binding.Valid() && outbox.ValidDestination(p.stream)
}

type Worker struct {
	river.WorkerDefaults[outbox.PublishEventV1]
	Pool    *pgxpool.Pool
	Policy  Policy
	Publish func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error)
}

type confirmation struct {
	Stream    string `json:"stream"`
	Sequence  uint64 `json:"sequence"`
	Duplicate bool   `json:"duplicate"`
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Publish == nil || !w.Policy.valid() || w.Policy.verify != nil && w.Pool == nil {
		return errConfiguration
	}
	return nil
}

func (w *Worker) authorize(ctx context.Context, job *river.Job[outbox.PublishEventV1]) (event.Message, error) {
	pub := job.Args
	if job.Queue != outbox.Queue {
		return event.Message{}, river.JobCancel(ErrMismatch)
	}
	if w.Policy.verify == nil {
		msg, _, err := pub.BoundMessage(w.Policy.binding)
		if err != nil || pub.Destination != w.Policy.stream {
			return event.Message{}, river.JobCancel(ErrMismatch)
		}
		return msg, nil
	}
	msg, err := pub.Message()
	if err != nil {
		return event.Message{}, river.JobCancel(ErrMismatch)
	}
	err = w.Policy.verify(ctx, w.Pool, job.ID, pub)
	switch {
	case err == nil:
		return msg, nil
	case errors.Is(err, outbox.ErrInvalid):
		return event.Message{}, river.JobCancel(ErrMismatch)
	case errors.Is(err, pgx.ErrNoRows):
		return event.Message{}, river.JobCancel(ErrMissing)
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return event.Message{}, ctx.Err()
	default:
		return event.Message{}, ErrRead
	}
}

func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEventV1]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	msg, err := w.authorize(ctx, job)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pub := job.Args
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx, span := startPublishSpan(ctx, pub.ApprovedTraceparent, job.Attempt > 1)
	defer span.End()
	if trace := correlation.Traceparent(ctx); trace != "" {
		msg.Header["traceparent"] = []string{trace}
	}
	ack, err := w.Publish(ctx, pub.Destination, &nats.Msg{
		Subject: msg.Subject, Header: msg.Header, Data: msg.Data,
	})
	if err != nil {
		return classifyPublishError(err)
	}
	if ack == nil || ack.Stream != pub.Destination || ack.Sequence == 0 {
		return ErrUnconfirmed
	}
	return river.MetadataSet(ctx, "publication", confirmation{
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}

func startPublishSpan(ctx context.Context, parent string, retry bool) (context.Context, trace.Span) {
	const name = "outbox.publish"
	active := trace.SpanContextFromContext(ctx)
	approved := correlation.ParseTraceparent(parent)
	if active.IsValid() && (retry || !approved.IsValid() || active.TraceID() == approved.TraceID()) {
		return otel.Tracer(event.ScopeName).Start(ctx, name) //nolint:spancheck // caller ends returned span
	}
	return event.StartAttempt(ctx, event.Attempt{Name: name, Parent: parent, Retry: retry})
}

func classifyPublishError(err error) error {
	for ; err != nil; err = errors.Unwrap(err) {
		switch err {
		case jetstream.ErrUnavailable: //nolint:errorlint // single-chain unwrap intentionally refuses joined errors
			return ErrUnavailable
		case jetstream.ErrRejected:
			return ErrRejected
		}
	}
	return ErrUnconfirmed
}
