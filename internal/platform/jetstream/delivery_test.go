package jetstream_test

import (
	"errors"
	"testing"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
)

func TestDeploymentDelivery(t *testing.T) {
	if jetstream.PullBytes(js.ConsumerConfig{}) != 128<<10 ||
		jetstream.PullBytes(js.ConsumerConfig{MaxRequestMaxBytes: 32 << 10}) != 32<<10 ||
		jetstream.PullBytes(js.ConsumerConfig{MaxRequestMaxBytes: 256 << 10}) != 128<<10 {
		t.Fatal("PullBytes did not enforce the smaller of local and broker limits")
	}
	spec := jetstream.ConsumerSpec{Stream: "PARCELS", Durable: "LEDGER", Subject: "parcel.shipped.v1", HandlerBudget: time.Second}
	stream := js.StreamConfig{Name: "PARCELS", Subjects: []string{"parcel.shipped.v1"}, Storage: js.FileStorage, Retention: js.LimitsPolicy, MaxMsgSize: 64 << 10}
	consumer := js.ConsumerInfo{Stream: "PARCELS", Config: js.ConsumerConfig{
		Durable: "LEDGER", FilterSubject: "parcel.shipped.v1", AckPolicy: js.AckExplicitPolicy,
		AckWait: time.Second, MaxDeliver: 3, MaxRequestExpires: time.Second,
	}}
	if err := spec.CheckDelivery(stream, &consumer); err != nil {
		t.Fatal(err)
	}
	maxBoundaryStream := stream
	maxBoundaryStream.MaxMsgSize = 120 << 10
	maxBoundaryConsumer := consumer
	maxBoundaryConsumer.Config.MaxRequestMaxBytes = 256 << 10
	if err := spec.CheckDelivery(maxBoundaryStream, &maxBoundaryConsumer); err != nil {
		t.Fatalf("rejected message size strictly under local cap: %v", err)
	}
	if err := spec.CheckDelivery(stream, nil); !errors.Is(err, jetstream.ErrConsumer) {
		t.Fatalf("nil consumer returned %v", err)
	}
	emptyStreamSpec := spec
	emptyStreamSpec.Stream = ""
	emptyStream := stream
	emptyStream.Name = ""
	if err := emptyStreamSpec.CheckDelivery(emptyStream, &consumer); !errors.Is(err, jetstream.ErrStream) {
		t.Fatalf("empty stream spec returned %v", err)
	}
	emptyDurableSpec := spec
	emptyDurableSpec.Durable = ""
	ephemeral := consumer
	ephemeral.Config.Durable = ""
	if err := emptyDurableSpec.CheckDelivery(stream, &ephemeral); !errors.Is(err, jetstream.ErrConsumer) {
		t.Fatalf("empty durable spec returned %v", err)
	}
	for _, tc := range []struct {
		name   string
		want   error
		change func(*js.StreamConfig, *js.ConsumerInfo)
	}{
		{name: "wrong stream", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Name = "OTHER" }},
		{name: "subject rewrite", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) {
			s.SubjectTransform = &js.SubjectTransformConfig{Source: spec.Subject, Destination: "parcel.normalized.v1"}
		}},
		{name: "push delivery", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.DeliverSubject = "delivery.ledger" }},
		{name: "priority group", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) {
			c.Config.PriorityPolicy = js.PriorityPolicyOverflow
			c.Config.PriorityGroups = []string{"required"}
		}},
		{name: "unlimited pending", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.MaxAckPending = -1 }},
		{name: "no room for subject", want: jetstream.ErrConsumer, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = (128 << 10) - 1 }},
		{name: "no room for ACK reply", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) {
			c.Config.MaxRequestMaxBytes = (64 << 10) + len(spec.Subject)
		}},
		{name: "wrong consumer stream", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Stream = "OTHER" }},
		{name: "wrong filter", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.FilterSubject = "parcel.returned.v1" }},
		{name: "no confirmation", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.NoAck = true }},
		{name: "sealed", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Sealed = true }},
		{name: "memory", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Storage = js.MemoryStorage }},
		{name: "work queue", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Retention = js.WorkQueuePolicy }},
		{name: "unbounded negative", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = -1 }},
		{name: "unbounded zero", want: jetstream.ErrStream, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = 0 }},
		{name: "local limit", want: jetstream.ErrConsumer, change: func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = 200 << 10 }},
		{name: "local cap below broker limit", want: jetstream.ErrConsumer, change: func(s *js.StreamConfig, c *js.ConsumerInfo) {
			s.MaxMsgSize = 128 << 10
			c.Config.MaxRequestMaxBytes = 256 << 10
		}},
		{name: "broker limit", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.MaxRequestMaxBytes = 32 << 10 }},
		{name: "no room for delivery headers", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.MaxRequestMaxBytes = 64 << 10 }},
		{name: "late retry", want: jetstream.ErrConsumer, change: func(_ *js.StreamConfig, c *js.ConsumerInfo) {
			c.Config.BackOff = []time.Duration{time.Second, time.Millisecond}
		}},
	} {
		s, c := stream, consumer
		tc.change(&s, &c)
		if err := spec.CheckDelivery(s, &c); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}
