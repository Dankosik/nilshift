package relay

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/service/ctxerr"
)

type reasonError string

func (e reasonError) Error() string     { return string(e) }
func (e reasonError) JobReason() string { return string(e) }

const (
	ErrMissing     reasonError = "publication_missing"
	ErrMismatch    reasonError = "publication_mismatch"
	ErrRead        reasonError = "publication_read"
	ErrUnavailable reasonError = "publication_unavailable"
	ErrRejected    reasonError = "publication_rejected"
	ErrUnconfirmed reasonError = "publication_unconfirmed"
)

func verificationError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, outbox.ErrInvalid), errors.Is(err, event.ErrInvalid), errors.Is(err, event.ErrUnsupported):
		return river.JobCancel(ErrMismatch)
	case errors.Is(err, pgx.ErrNoRows):
		return river.JobCancel(ErrMissing)
	}
	if ctxerr.Only(ctx, err) {
		return ctx.Err()
	}
	return ErrRead
}

func publishError(err error) reasonError {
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
