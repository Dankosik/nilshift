package relay

import (
	"context"
	"errors"
	"time"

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

type Worker struct {
	river.WorkerDefaults[outbox.PublishEventV1]
	Authorize func(ctx context.Context, jobID int64, pub outbox.PublishEventV1) error
	Publish   func(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error)
}

type confirmation struct {
	Stream    string `json:"stream"`
	Sequence  uint64 `json:"sequence"`
	Duplicate bool   `json:"duplicate"`
}

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Publish == nil {
		return errConfiguration
	}
	return nil
}

func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEventV1]) error {
	pub := job.Args
	msg, err := pub.Message()
	if err != nil || job.Queue != outbox.Queue {
		return outbox.ErrInvalid
	}
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	var authErr error
	if w.Authorize != nil {
		authErr = w.Authorize(ctx, job.ID, pub)
	}
	if ctx.Err() == context.Canceled && (authErr == nil || errors.Is(authErr, context.Canceled)) {
		return context.Canceled
	}
	if authErr != nil {
		return ErrNotAuthorized
	}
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
