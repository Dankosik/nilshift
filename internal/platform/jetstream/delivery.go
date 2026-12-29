package jetstream

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/service/configerr"
)

const PullExpiry = time.Second

var (
	ErrConsumer = errors.New("jetstream_consumer")
	ErrStream   = errors.New("jetstream_stream")
)

func (c *Client) Publish(ctx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	if stream == "" {
		return nil, ErrStream
	}
	return c.JS.PublishMsg(ctx, msg, js.WithExpectStream(stream), js.WithRetryAttempts(0))
}

type ConsumerSpec struct {
	Stream        string
	Durable       string
	Subject       string
	HandlerBudget time.Duration
}

func (c *Client) Bind(ctx context.Context, spec ConsumerSpec) (js.Consumer, error) {
	if c == nil || c.JS == nil {
		return nil, ErrUnavailable
	}
	consumer, err := c.JS.Consumer(ctx, spec.Stream, spec.Durable)
	if err != nil {
		switch {
		case errors.Is(err, js.ErrInvalidConsumerName):
			return nil, ErrConfig.Field("Durable", configerr.Invalid)
		case errors.Is(err, js.ErrInvalidStreamName), errors.Is(err, js.ErrStreamNameRequired):
			return nil, ErrConfig.Field("Stream", configerr.Invalid)
		case errors.Is(err, js.ErrConsumerNotFound), errors.Is(err, js.ErrNotPullConsumer), errors.Is(err, js.ErrStreamNotFound):
			return nil, ErrConsumer
		case errors.Is(err, context.Canceled):
			return nil, context.Canceled
		case c.permissionDenied():
			return nil, ErrPermission
		case errors.Is(err, context.DeadlineExceeded):
			return nil, context.DeadlineExceeded
		default:
			return nil, ErrUnavailable
		}
	}
	info := consumer.CachedInfo()
	if info == nil {
		return nil, ErrConsumer
	}
	if err := checkConsumer(info.Config, spec); err != nil {
		return nil, errors.Join(ErrConsumer, err)
	}
	return consumer, nil
}

func PullBytes(cfg js.ConsumerConfig) int {
	const limit = 128 << 10
	if cfg.MaxRequestMaxBytes > 0 {
		return min(limit, cfg.MaxRequestMaxBytes)
	}
	return limit
}

func (spec ConsumerSpec) CheckDelivery(stream js.StreamConfig, consumer *js.ConsumerInfo) error {
	if spec.Stream == "" || stream.Name != spec.Stream || stream.Storage != js.FileStorage ||
		stream.Retention != js.LimitsPolicy || stream.NoAck || stream.Sealed || stream.MaxMsgSize <= 0 || stream.SubjectTransform != nil {
		return ErrStream
	}
	if consumer == nil || consumer.Stream != spec.Stream {
		return ErrConsumer
	}
	if err := checkConsumer(consumer.Config, spec); err != nil {
		return errors.Join(ErrConsumer, err)
	}
	const maxUint64Digits = 20
	const ackFields = 5
	ackBytes := len("$JS.ACK..") + len(spec.Stream) + len(spec.Durable) + ackFields*(1+maxUint64Digits)
	if int(stream.MaxMsgSize) > PullBytes(consumer.Config)-len(spec.Subject)-ackBytes {
		return ErrConsumer
	}
	return nil
}

func checkConsumer(cfg js.ConsumerConfig, spec ConsumerSpec) error {
	if spec.Durable == "" || cfg.Durable != spec.Durable {
		return ErrConfig.Field("Durable", configerr.Conflict)
	}
	if spec.Subject == "" || cfg.FilterSubject != spec.Subject {
		return ErrConfig.Field("FilterSubject", configerr.Conflict)
	}
	_, err := checkPullProfile(cfg, spec.HandlerBudget)
	return err
}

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
	case len(cfg.BackOff) > limit || len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0]:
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
