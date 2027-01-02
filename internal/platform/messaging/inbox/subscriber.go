package inbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/codes"

	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

const (
	// HandlerBudget is the per-message budget for processing plus broker
	// ACK/Term; JetStream AckWait must be at least this duration.
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

// Subscriber pulls messages one at a time from a JetStream pull consumer and
// executes them through Process with commit-before-ACK semantics.
type Subscriber struct {
	pool *pgxpool.Pool
	// OnIteratorOpen runs once after the pull iterator opens and before fetching
	// messages; its returned stop func runs before the iterator stops on exit.
	OnIteratorOpen func() (stop func(), err error)
}

// NewSubscriber verifies inbox database access on pool and returns a Subscriber.
func NewSubscriber(ctx context.Context, pool *pgxpool.Pool) (*Subscriber, error) {
	if err := CheckInboxAccess(ctx, pool); err != nil {
		return nil, err
	}
	return &Subscriber{pool: pool}, nil
}

// Run pulls messages sequentially from consumer until ctx is canceled or a
// fatal pull/metadata error occurs. Each message is processed detached from
// ctx cancellation under HandlerBudget (reserving 500ms for DoubleAck/Term),
// sending DoubleAck after commit, Term after quarantine, and neither on
// retryable or uncertain outcomes.
func (s *Subscriber) Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, apply Handler) error {
	if s == nil || s.pool == nil || !apply.Valid() || apply.consumer != logicalConsumer {
		return configerr.ErrAssembly
	}
	info, maxDeliver, err := checkSubscription(consumer, generation)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	iter, err := consumer.Messages(
		js.PullMaxMessagesWithBytesLimit(1, jetstream.PullBytes(info.Config)),
		js.PullExpiry(jetstream.PullExpiry),
		js.WithMessagesErrOnMissingHeartbeat(false),
	)
	if err != nil {
		return ErrPull
	}
	defer iter.Stop()
	if s.OnIteratorOpen != nil {
		stop, err := s.OnIteratorOpen()
		if err != nil {
			return err
		}
		if stop != nil {
			defer stop()
		}
	}

	for ctx.Err() == nil {
		msg, err := iter.Next(js.NextContext(ctx))
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, js.ErrConsumerDeleted) {
				return jetstream.ErrConsumer
			}
			return ErrFetch
		}
		delivery, attempt, err := buildDelivery(msg, info, maxDeliver, logicalConsumer, generation)
		if err != nil {
			return err
		}
		if err := s.consume(ctx, msg, delivery, attempt, apply); err != nil {
			return err
		}
	}
	return nil
}

func checkSubscription(consumer js.Consumer, generation string) (*js.ConsumerInfo, uint64, error) {
	if isNilHandle(consumer) {
		return nil, 0, configerr.ErrAssembly
	}
	info, maxDeliver := jetstream.CheckedPullInfo(consumer, HandlerBudget)
	if info == nil {
		return nil, 0, ErrConfig.Field("Consumer", configerr.Invalid)
	}
	if !ValidSubscriptionName(generation) {
		return nil, 0, ErrConfig.Field("Generation", configerr.Invalid)
	}
	return info, maxDeliver, nil
}

func buildDelivery(msg js.Msg, info *js.ConsumerInfo, maxDeliver uint64, logicalConsumer, generation string) (Delivery, uint64, error) {
	md, err := msg.Metadata()
	if err != nil || md == nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
		return Delivery{}, 0, ErrMetadataMismatch
	}
	return Delivery{
		LogicalConsumer: logicalConsumer,
		Stream:          md.Stream,
		Generation:      generation,
		Sequence:        md.Sequence.Stream,
		Message:         event.Message{Subject: msg.Subject(), Data: msg.Data()},
		Final:           md.NumDelivered >= maxDeliver,
	}, md.NumDelivered, nil
}

func (s *Subscriber) consume(parent context.Context, msg js.Msg, d Delivery, attempt uint64, apply Handler) (failure error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), HandlerBudget)
	defer cancel()
	retry := attempt > 1
	ctx, span := correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:      "messaging",
		Name:       "inbox.receive",
		Parent:     msg.Headers().Get("traceparent"),
		LinkParent: retry,
	})
	defer span.End()
	log := deliveryLogger(d).With(slog.Uint64("attempt", attempt))
	defer func() {
		if recover() != nil {
			span.SetStatus(codes.Error, "inbox_panic")
			log.ErrorContext(ctx, "inbox_panic")
			failure = errDeliveryInterrupted
		}
	}()
	log.InfoContext(ctx, "inbox_received")
	if retry {
		log.InfoContext(ctx, "inbox_redelivery")
	}
	err := processDelivery(ctx, HandlerBudget-ackReserve, s.pool, d, apply)
	switch {
	case err == nil:
		if ackErr := msg.DoubleAck(ctx); ackErr != nil {
			span.SetStatus(codes.Error, "inbox_ack_uncertain")
			observeDelivery(ctx, "ack", "uncertain")
			log.ErrorContext(ctx, "inbox_ack_uncertain", brokerCause(ackErr))
			return nil
		}
		log.InfoContext(ctx, "inbox_acknowledged")
		observeDelivery(ctx, "ack", "success")
	case errors.Is(err, ErrUncertain):
		span.SetStatus(codes.Error, "inbox_uncertain")
		log.ErrorContext(ctx, "inbox_uncertain", processingCause(ctx, err))
	case errors.Is(err, ErrQuarantined):
		if termErr := msg.Term(); termErr != nil {
			span.SetStatus(codes.Error, "inbox_term_uncertain")
			log.ErrorContext(ctx, "inbox_term_uncertain", brokerCause(termErr))
			return nil
		}
		log.InfoContext(ctx, "inbox_term_sent")
	case d.Final:
		span.SetStatus(codes.Error, "inbox_final_capture_failed")
		log.ErrorContext(ctx, "inbox_final_capture_failed", processingCause(ctx, err))
	default:
		span.SetStatus(codes.Error, "inbox_retry")
		log.InfoContext(ctx, "inbox_retry", processingCause(ctx, err))
	}
	return nil
}

func processingCause(ctx context.Context, err error) slog.Attr {
	kind, cause := postgres.Classify(context.WithoutCancel(ctx), err)
	if kind == postgres.Other {
		cause = "unknown"
	}
	return slog.String("processing_cause", cause)
}

func brokerCause(err error) slog.Attr {
	cause := "unknown"
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		cause = "deadline"
	case errors.Is(err, nats.ErrConnectionClosed), errors.Is(err, nats.ErrDisconnected), errors.Is(err, nats.ErrReconnectBufExceeded):
		cause = "connection"
	}
	return slog.String("broker_cause", cause)
}
