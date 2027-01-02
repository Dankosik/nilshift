package jetstream

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/service/configerr"
)

const (
	// PullExpiry is the maximum server-side wait duration per JetStream pull batch.
	PullExpiry = time.Second

	maxPullBytes     = 128 << 10
	ackSubjectPrefix = "$JS.ACK.."
	ackCounterFields = 5
	maxUint64Digits  = 20
)

var (
	// ErrConsumer indicates a missing, incompatible, or deleted pull consumer.
	ErrConsumer = errors.New("jetstream_consumer")
	// ErrStream indicates an empty or misconfigured JetStream stream.
	ErrStream = errors.New("jetstream_stream")
)

// Publish publishes msg to stream with expected-stream validation and zero
// client-side retries so the caller owns retry policy. It never mutates msg or
// msg.Header.
func (c *Client) Publish(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	if stream == "" {
		return nil, ErrStream
	}
	if msg == nil {
		return nil, nats.ErrInvalidMsg
	}
	outgoing := *msg
	outgoing.Header = maps.Clone(msg.Header)
	return c.JS.PublishMsg(ctx, &outgoing, js.WithExpectStream(stream), js.WithRetryAttempts(0))
}

// ConsumerSpec describes the expected durable pull consumer and handler time
// budget enforced by Bind and CheckDelivery.
type ConsumerSpec struct {
	Stream        string
	Durable       string
	Subject       string
	HandlerBudget time.Duration
}

// Bind looks up the pre-provisioned durable pull consumer matching spec and
// validates its filter subject, durability, explicit-ack policy, and
// AckWait/BackOff >= HandlerBudget.
func (c *Client) Bind(ctx context.Context, spec ConsumerSpec) (js.Consumer, error) {
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	consumer, err := c.JS.Consumer(ctx, spec.Stream, spec.Durable)
	if err != nil {
		return nil, c.bindError(err)
	}
	if err := spec.checkConsumer(consumer.CachedInfo()); err != nil {
		return nil, err
	}
	return consumer, nil
}

func (c *Client) bindError(err error) error {
	switch {
	case errors.Is(err, js.ErrInvalidConsumerName):
		return ErrConfig.Field("Durable", configerr.Invalid)
	case errors.Is(err, js.ErrInvalidStreamName), errors.Is(err, js.ErrStreamNameRequired):
		return ErrConfig.Field("Stream", configerr.Invalid)
	case errors.Is(err, js.ErrConsumerNotFound), errors.Is(err, js.ErrNotPullConsumer), errors.Is(err, js.ErrStreamNotFound):
		return ErrConsumer
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case c.permissionDenied():
		return ErrPermission
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return ErrUnavailable
	}
}

// PullBytes returns the per-pull byte cap for cfg, bounded at 128 KiB.
func PullBytes(cfg js.ConsumerConfig) int {
	if cfg.MaxRequestMaxBytes > 0 {
		return min(maxPullBytes, cfg.MaxRequestMaxBytes)
	}
	return maxPullBytes
}

// CheckDelivery validates that stream (file storage, limits retention, ack
// enabled, unsealed, bounded MaxMsgSize, no subject transform) and consumer
// satisfy spec and fit maximum message plus ACK overhead within PullBytes.
func (spec ConsumerSpec) CheckDelivery(stream js.StreamConfig, consumer *js.ConsumerInfo) error {
	if !validStreamConfig(spec.Stream, stream) {
		return ErrStream
	}
	if err := spec.checkConsumer(consumer); err != nil {
		return err
	}
	overhead := deliveryOverheadBytes(spec.Stream, spec.Durable, spec.Subject)
	if int(stream.MaxMsgSize) > PullBytes(consumer.Config)-overhead {
		return ErrConsumer
	}
	return nil
}

func validStreamConfig(expected string, cfg js.StreamConfig) bool {
	return expected != "" &&
		cfg.Name == expected &&
		cfg.Storage == js.FileStorage &&
		cfg.Retention == js.LimitsPolicy &&
		!cfg.NoAck &&
		!cfg.Sealed &&
		cfg.MaxMsgSize > 0 &&
		cfg.SubjectTransform == nil
}

func deliveryOverheadBytes(stream, durable, subject string) int {
	ackReplyBytes := len(ackSubjectPrefix) + len(stream) + len(durable) + ackCounterFields*(1+maxUint64Digits)
	return len(subject) + ackReplyBytes
}

func (spec ConsumerSpec) checkConsumer(info *js.ConsumerInfo) error {
	if info == nil || info.Stream != spec.Stream {
		return ErrConsumer
	}
	if err := spec.checkConsumerConfig(info.Config); err != nil {
		return errors.Join(ErrConsumer, err)
	}
	return nil
}

func (spec ConsumerSpec) checkConsumerConfig(cfg js.ConsumerConfig) error {
	switch {
	case spec.Durable == "" || cfg.Durable != spec.Durable:
		return ErrConfig.Field("Durable", configerr.Conflict)
	case spec.Subject == "" || cfg.FilterSubject != spec.Subject:
		return ErrConfig.Field("FilterSubject", configerr.Conflict)
	default:
		_, err := checkPullProfile(cfg, spec.HandlerBudget)
		return err
	}
}

// CheckedPullInfo validates consumer's cached configuration against
// handlerBudget and returns its info and MaxDeliver limit, or (nil, 0) if
// invalid.
func CheckedPullInfo(consumer js.Consumer, handlerBudget time.Duration) (info *js.ConsumerInfo, maxDeliver uint64) {
	if consumer == nil {
		return nil, 0
	}
	info = consumer.CachedInfo()
	if info == nil {
		return nil, 0
	}
	maxDeliver, err := checkPullProfile(info.Config, handlerBudget)
	if err != nil {
		return nil, 0
	}
	return info, maxDeliver
}

func checkPullProfile(cfg js.ConsumerConfig, handlerBudget time.Duration) (uint64, error) {
	limit := cfg.MaxDeliver
	switch {
	case cfg.Durable == "":
		return 0, ErrConfig.Field("Durable", configerr.Required)
	case cfg.MemoryStorage:
		return 0, ErrConfig.Field("MemoryStorage", configerr.Unsupported)
	case cfg.FilterSubject == "" || len(cfg.FilterSubjects) > 0:
		return 0, ErrConfig.Field("FilterSubject", configerr.Conflict)
	case cfg.AckPolicy != js.AckExplicitPolicy:
		return 0, ErrConfig.Field("AckPolicy", configerr.Unsupported)
	case cfg.DeliverPolicy != js.DeliverAllPolicy:
		return 0, ErrConfig.Field("DeliverPolicy", configerr.Unsupported)
	case cfg.HeadersOnly:
		return 0, ErrConfig.Field("HeadersOnly", configerr.Unsupported)
	case cfg.DeliverSubject != "":
		return 0, ErrConfig.Field("DeliverSubject", configerr.Unsupported)
	case len(cfg.PriorityGroups) > 0:
		return 0, ErrConfig.Field("PriorityGroups", configerr.Unsupported)
	case cfg.MaxAckPending < 0:
		return 0, ErrConfig.Field("MaxAckPending", configerr.OutOfRange)
	case cfg.InactiveThreshold != 0:
		return 0, ErrConfig.Field("InactiveThreshold", configerr.Unsupported)
	case limit < 1:
		return 0, ErrConfig.Field("MaxDeliver", configerr.OutOfRange)
	case cfg.MaxRequestMaxBytes < 0:
		return 0, ErrConfig.Field("MaxRequestMaxBytes", configerr.OutOfRange)
	case cfg.MaxRequestExpires < PullExpiry:
		return 0, ErrConfig.Field("MaxRequestExpires", configerr.OutOfRange)
	case handlerBudget <= 0:
		return 0, ErrConfig.Field("HandlerBudget", configerr.OutOfRange)
	case len(cfg.BackOff) > limit || (len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0]):
		return 0, ErrConfig.Field("BackOff", configerr.Conflict)
	}
	for _, interval := range cfg.BackOff {
		if interval < handlerBudget {
			return 0, ErrConfig.Field("BackOff", configerr.OutOfRange)
		}
	}
	if cfg.AckWait < handlerBudget {
		return 0, ErrConfig.Field("AckWait", configerr.OutOfRange)
	}
	return uint64(limit), nil
}
