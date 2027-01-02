package relay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/service/ctxerr"
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	// ErrMissing cancels a relay job when its source record no longer exists.
	ErrMissing reasonError = "publication_missing"
	// ErrMismatch cancels a relay job when its queue, envelope, stream, or reference fails verification.
	ErrMismatch reasonError = "publication_mismatch"
	// ErrRead marks a transient database verification failure eligible for River retry.
	ErrRead reasonError = "publication_read"
	// ErrUnavailable marks a transient JetStream reachability or no-responder error.
	ErrUnavailable reasonError = "publication_unavailable"
	// ErrRejected marks a broker 4xx or max-payload rejection.
	ErrRejected reasonError = "publication_rejected"
	// ErrUnconfirmed marks an unacknowledged or ambiguous JetStream publish outcome.
	ErrUnconfirmed reasonError = "publication_unconfirmed"
)

func verificationError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, outbox.ErrInvalid), errors.Is(err, event.ErrInvalid), errors.Is(err, event.ErrUnsupported):
		return river.JobCancel(ErrMismatch)
	case errors.Is(err, pgx.ErrNoRows):
		return river.JobCancel(ErrMissing)
	case ctxerr.Only(ctx, err):
		return ctx.Err()
	default:
		return ErrRead
	}
}

func publishError(err error) reasonError {
	switch {
	case errors.Is(err, nats.ErrReconnectBufExceeded), errors.Is(err, js.ErrNoStreamResponse):
		return ErrUnavailable
	case errors.Is(err, nats.ErrMaxPayload), isBrokerClientRejection(err):
		return ErrRejected
	default:
		return ErrUnconfirmed
	}
}

func isBrokerClientRejection(err error) bool {
	api, ok := errors.AsType[*js.APIError](err)
	return ok && api.Code >= 400 && api.Code < 500 && api.ErrorCode != 0
}
