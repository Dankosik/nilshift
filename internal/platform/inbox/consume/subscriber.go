package inbox

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	HandlerBudget = 2 * time.Second
	ackReserve    = 500 * time.Millisecond
)

var (
	ErrPull             = errors.New("inbox pull failed")
	ErrFetch            = errors.New("inbox fetch failed")
	ErrMetadataMismatch = errors.New("inbox metadata mismatch")
)

func ValidSubscriptionName(name string) bool {
	return name != "" && strings.TrimSpace(name) == name
}

type Subscriber struct {
	pool           *pgxpool.Pool
	OnIteratorOpen func() (stop func(), err error)
}

func NewSubscriber(ctx context.Context, pool *pgxpool.Pool) (*Subscriber, error) {
	if err := CheckInboxAccess(ctx, pool); err != nil {
		return nil, err
	}
	return &Subscriber{pool: pool}, nil
}

func ValidateSubscription(consumer js.Consumer, logicalConsumer, generation string) error {
	_, _, err := checkSubscription(consumer, logicalConsumer, generation)
	return err
}

func checkSubscription(consumer js.Consumer, logicalConsumer, generation string) (info *js.ConsumerInfo, maxDeliver uint64, err error) {
	if consumer == nil {
		return nil, 0, configerr.ErrAssembly
	}
	info, maxDeliver = jetstream.CheckedPullInfo(consumer)
	if info == nil {
		return nil, 0, ErrConfig.Field("Consumer", configerr.Invalid)
	}
	if !ValidSubscriptionName(logicalConsumer) {
		return nil, 0, ErrConfig.Field("LogicalConsumer", configerr.Invalid)
	}
	if !ValidSubscriptionName(generation) {
		return nil, 0, ErrConfig.Field("Generation", configerr.Invalid)
	}
	return info, maxDeliver, nil
}

func (s *Subscriber) Run(ctx context.Context, consumer js.Consumer, logicalConsumer, generation string, apply Handler) error {
	if s == nil || s.pool == nil || !apply.Valid() {
		return configerr.ErrAssembly
	}
	info, maxDeliver, err := checkSubscription(consumer, logicalConsumer, generation)
	if err != nil {
		return err
	}
	if ctx.Err() != nil {
		return nil
	}
	iter, err := consumer.Messages(
		js.PullMaxMessagesWithBytesLimit(1, info.Config.MaxRequestMaxBytes),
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
			return ErrFetch
		}
		md, mdErr := msg.Metadata()
		if mdErr != nil || md.Stream != info.Stream || md.Consumer != info.Name || md.Sequence.Stream == 0 || md.NumDelivered == 0 {
			return ErrMetadataMismatch
		}
		d := Delivery{
			LogicalConsumer: logicalConsumer, Stream: md.Stream, Generation: generation, Sequence: md.Sequence.Stream,
			Message: event.Message{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()},
			Final:   md.NumDelivered >= maxDeliver,
		}
		if err := s.consume(ctx, msg, d, &info.Config, md.NumDelivered, apply); err != nil {
			return err
		}
	}
	return nil
}

func retryDelay(cfg *js.ConsumerConfig, attempt uint64) time.Duration {
	delay := cfg.AckWait
	if n := len(cfg.BackOff); n != 0 {
		delay = cfg.BackOff[min(attempt, uint64(n))-1]
	}
	if delay <= HandlerBudget {
		return HandlerBudget
	}
	return delay - rand.N(min(delay/10, delay-HandlerBudget)) //nolint:gosec // G404: non-security retry jitter
}

func (s *Subscriber) consume(parent context.Context, msg js.Msg, d Delivery, cfg *js.ConsumerConfig, attempt uint64, apply Handler) (failure error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), HandlerBudget)
	defer cancel()
	retry := attempt > 1
	var span trace.Span
	if retry {
		ctx, span = d.Message.StartRetryAttempt(ctx, "inbox.receive")
	} else {
		ctx, span = d.Message.StartAttempt(ctx, "inbox.receive")
	}
	defer span.End()
	log := deliveryLogger(d).With(slog.Uint64("attempt", attempt))
	defer func() {
		if recover() != nil {
			span.SetStatus(codes.Error, "inbox_panic")
			log.ErrorContext(ctx, "inbox_panic")
			failure = errors.New("inbox delivery interrupted")
		}
	}()
	log.InfoContext(ctx, "inbox_received")
	if retry {
		log.InfoContext(ctx, "inbox_redelivery")
	}
	work, stop := context.WithTimeout(ctx, HandlerBudget-ackReserve)
	defer stop()
	err := process(ctx, work, s.pool, d, apply)
	switch {
	case err == nil:
		if ackErr := msg.DoubleAck(ctx); ackErr != nil {
			observeDelivery(ctx, "ack", "uncertain")
			log.ErrorContext(ctx, "inbox_ack_uncertain", brokerCause(ackErr))
			return nil
		}
		log.InfoContext(ctx, "inbox_acknowledged")
		observeDelivery(ctx, "ack", "success")
	case errors.Is(err, ErrUncertain):
		log.ErrorContext(ctx, "inbox_uncertain", processingCause(ctx, err))
	case errors.Is(err, ErrQuarantined):
		if termErr := msg.Term(); termErr != nil {
			log.ErrorContext(ctx, "inbox_term_uncertain", brokerCause(termErr))
			return nil
		}
		log.InfoContext(ctx, "inbox_terminated")
	default:
		delay := retryDelay(cfg, attempt)
		if nakErr := msg.NakWithDelay(delay); nakErr != nil {
			log.ErrorContext(ctx, "inbox_retry_uncertain", slog.Duration("retry_delay", delay),
				processingCause(ctx, err), brokerCause(nakErr))
			return nil
		}
		log.InfoContext(ctx, "inbox_retry", slog.Duration("retry_delay", delay), processingCause(ctx, err))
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
