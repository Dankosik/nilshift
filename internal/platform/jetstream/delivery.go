package jetstream

import (
	"context"
	"errors"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/service/configerr"
)

const (
	PullExpiry = time.Second
)

var (
	ErrConsumer = errors.New("jetstream_consumer")
	ErrStream   = errors.New("jetstream_stream")
)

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
		return nil, ErrUnavailable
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
		stream.Retention != js.LimitsPolicy || stream.NoAck || stream.Sealed || stream.MaxMsgSize <= 0 {
		return ErrStream
	}
	if consumer == nil || consumer.Stream != spec.Stream {
		return ErrConsumer
	}
	if err := checkConsumer(consumer.Config, spec); err != nil {
		return errors.Join(ErrConsumer, err)
	}
	if int(stream.MaxMsgSize) >= PullBytes(consumer.Config) {
		return ErrConsumer
	}
	return nil
}

func checkConsumer(cfg js.ConsumerConfig, spec ConsumerSpec) error {
	switch {
	case spec.Durable == "" || cfg.Durable != spec.Durable:
		return ErrConfig.Field("Durable", configerr.Conflict)
	case cfg.MemoryStorage:
		return ErrConfig.Field("MemoryStorage", configerr.Unsupported)
	case spec.Subject == "" || cfg.FilterSubject != spec.Subject || len(cfg.FilterSubjects) > 0:
		return ErrConfig.Field("FilterSubject", configerr.Conflict)
	case cfg.AckPolicy != js.AckExplicitPolicy:
		return ErrConfig.Field("AckPolicy", configerr.Unsupported)
	case cfg.DeliverPolicy != js.DeliverAllPolicy:
		return ErrConfig.Field("DeliverPolicy", configerr.Unsupported)
	case cfg.HeadersOnly:
		return ErrConfig.Field("HeadersOnly", configerr.Unsupported)
	case cfg.InactiveThreshold != 0:
		return ErrConfig.Field("InactiveThreshold", configerr.Unsupported)
	}
	return checkLimits(cfg, spec)
}

func checkPullLimits(cfg js.ConsumerConfig) (uint64, error) {
	limit := cfg.MaxDeliver
	switch {
	case limit < 1:
		return 0, ErrConfig.Field("MaxDeliver", configerr.OutOfRange)
	case cfg.MaxRequestMaxBytes < 0:
		return 0, ErrConfig.Field("MaxRequestMaxBytes", configerr.OutOfRange)
	case cfg.MaxRequestExpires < PullExpiry:
		return 0, ErrConfig.Field("MaxRequestExpires", configerr.OutOfRange)
	}
	return uint64(limit), nil
}

func CheckedPullInfo(consumer js.Consumer) (info *js.ConsumerInfo, maxDeliver uint64) {
	if consumer == nil {
		return nil, 0
	}
	info = consumer.CachedInfo()
	if info == nil {
		return nil, 0
	}
	maxDeliver, err := checkPullLimits(info.Config)
	if err != nil {
		return nil, 0
	}
	return info, maxDeliver
}

func checkLimits(cfg js.ConsumerConfig, spec ConsumerSpec) error {
	if _, err := checkPullLimits(cfg); err != nil {
		return err
	}
	if spec.HandlerBudget <= 0 {
		return ErrConfig.Field("HandlerBudget", configerr.OutOfRange)
	}
	if len(cfg.BackOff) > cfg.MaxDeliver || len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0] {
		return ErrConfig.Field("BackOff", configerr.Conflict)
	}
	for _, interval := range cfg.BackOff {
		if interval < spec.HandlerBudget {
			return ErrConfig.Field("BackOff", configerr.OutOfRange)
		}
	}
	if cfg.AckWait < spec.HandlerBudget {
		return ErrConfig.Field("AckWait", configerr.OutOfRange)
	}
	return nil
}
