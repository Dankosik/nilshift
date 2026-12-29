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

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/telemetry/correlation"
)

var errConfiguration = errors.New("publication_worker_incomplete")

type Verify func(context.Context, *pgxpool.Pool, outbox.Publication) error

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

func (w *Worker) ValidateWorker() error {
	if w == nil || w.Publish == nil || w.Verify == nil || w.Pool == nil {
		return errConfiguration
	}
	return nil
}

func (w *Worker) Work(ctx context.Context, job *river.Job[outbox.PublishEvent]) error {
	if err := w.ValidateWorker(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pub, err := job.Args.Open(job.ID)
	if job.Queue != outbox.Queue || err != nil {
		return river.JobCancel(ErrMismatch)
	}
	err = w.Verify(ctx, w.Pool, pub)
	switch {
	case err == nil:
	case errors.Is(err, outbox.ErrInvalid), errors.Is(err, event.ErrInvalid), errors.Is(err, event.ErrUnsupported):
		return river.JobCancel(ErrMismatch)
	case errors.Is(err, pgx.ErrNoRows):
		return river.JobCancel(ErrMissing)
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return ctx.Err()
	default:
		return ErrRead
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ctx, span := otel.Tracer("messaging").Start(ctx, "outbox.publish")
	defer span.End()
	msg := nats.NewMsg(pub.Subject)
	msg.Data = job.Args.Data
	msg.Header.Set(js.MsgIDHeader, pub.ID)
	if parent := correlation.Traceparent(ctx); parent != "" {
		msg.Header.Set("traceparent", parent)
	}
	ack, err := w.Publish(ctx, pub.Stream, msg)
	if err != nil {
		if errors.Is(err, nats.ErrReconnectBufExceeded) || errors.Is(err, js.ErrNoStreamResponse) {
			return ErrUnavailable
		}
		if errors.Is(err, nats.ErrMaxPayload) {
			return ErrRejected
		}
		if api, ok := errors.AsType[*js.APIError](err); ok && api.Code >= 400 && api.Code < 500 && api.ErrorCode != 0 {
			return ErrRejected
		}
		return ErrUnconfirmed
	}
	if ack == nil || ack.Stream != pub.Stream || ack.Sequence == 0 {
		return ErrUnconfirmed
	}
	return river.MetadataSet(ctx, "publication", confirmation{
		Stream:    ack.Stream,
		Sequence:  ack.Sequence,
		Duplicate: ack.Duplicate,
	})
}
