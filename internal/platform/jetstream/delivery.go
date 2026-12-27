package jetstream

import (
	"context"
	"errors"
	"time"

	js "github.com/nats-io/nats.go/jetstream"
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
	if info == nil || !spec.accepts(info.Config) {
		return nil, ErrConsumer
	}
	return consumer, nil
}

func (spec ConsumerSpec) accepts(cfg js.ConsumerConfig) bool {
	return spec.Durable != "" && cfg.Durable == spec.Durable && !cfg.MemoryStorage &&
		spec.Subject != "" && cfg.FilterSubject == spec.Subject && len(cfg.FilterSubjects) == 0 &&
		cfg.AckPolicy == js.AckExplicitPolicy && cfg.DeliverPolicy == js.DeliverAllPolicy &&
		!cfg.HeadersOnly && cfg.InactiveThreshold == 0 && validLimits(cfg, spec)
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
	if consumer == nil || consumer.Stream != spec.Stream || !spec.accepts(consumer.Config) ||
		int(stream.MaxMsgSize) >= PullBytes(consumer.Config) {
		return ErrConsumer
	}
	return nil
}

func CheckPullLimits(cfg js.ConsumerConfig) (maxDeliver uint64, ok bool) {
	limit := cfg.MaxDeliver
	if limit < 1 || cfg.MaxRequestMaxBytes < 0 || cfg.MaxRequestExpires < PullExpiry {
		return 0, false
	}
	return uint64(limit), true
}

func CheckedPullInfo(consumer js.Consumer) (info *js.ConsumerInfo, maxDeliver uint64) {
	if consumer == nil {
		return nil, 0
	}
	info = consumer.CachedInfo()
	if info == nil {
		return nil, 0
	}
	maxDeliver, ok := CheckPullLimits(info.Config)
	if !ok {
		return nil, 0
	}
	return info, maxDeliver
}

func validLimits(cfg js.ConsumerConfig, spec ConsumerSpec) bool {
	if spec.HandlerBudget <= 0 || len(cfg.BackOff) > cfg.MaxDeliver {
		return false
	}
	if _, ok := CheckPullLimits(cfg); !ok {
		return false
	}
	if len(cfg.BackOff) != 0 && cfg.AckWait != cfg.BackOff[0] {
		return false
	}
	for _, interval := range cfg.BackOff {
		if interval < spec.HandlerBudget {
			return false
		}
	}
	return cfg.AckWait >= spec.HandlerBudget
}
