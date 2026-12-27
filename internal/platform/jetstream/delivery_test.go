package jetstream_test

import (
	"testing"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/jetstream"
)

func TestDeploymentDelivery(t *testing.T) {
	spec := jetstream.ConsumerSpec{Stream: "PARCELS", Durable: "LEDGER", Subject: "parcel.shipped.v1", HandlerBudget: time.Second}
	stream := js.StreamConfig{Name: "PARCELS", Subjects: []string{"parcel.shipped.v1"}, Storage: js.FileStorage, Retention: js.LimitsPolicy, MaxMsgSize: 64 << 10}
	consumer := js.ConsumerInfo{Stream: "PARCELS", Config: js.ConsumerConfig{
		Durable: "LEDGER", FilterSubject: "parcel.shipped.v1", AckPolicy: js.AckExplicitPolicy,
		AckWait: time.Second, MaxDeliver: 3, MaxRequestExpires: time.Second,
	}}
	if err := spec.CheckDelivery(stream, &consumer); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*js.StreamConfig, *js.ConsumerInfo){
		"wrong stream":                 func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Name = "OTHER" },
		"wrong consumer stream":        func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Stream = "OTHER" },
		"wrong filter":                 func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.FilterSubject = "parcel.returned.v1" },
		"no confirmation":              func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.NoAck = true },
		"sealed":                       func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Sealed = true },
		"memory":                       func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Storage = js.MemoryStorage },
		"work queue":                   func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.Retention = js.WorkQueuePolicy },
		"unbounded":                    func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = -1 },
		"local limit":                  func(s *js.StreamConfig, _ *js.ConsumerInfo) { s.MaxMsgSize = 200 << 10 },
		"broker limit":                 func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.MaxRequestMaxBytes = 32 << 10 },
		"no room for delivery headers": func(_ *js.StreamConfig, c *js.ConsumerInfo) { c.Config.MaxRequestMaxBytes = 64 << 10 },
		"late retry": func(_ *js.StreamConfig, c *js.ConsumerInfo) {
			c.Config.BackOff = []time.Duration{time.Second, time.Millisecond}
		},
	} {
		s, c := stream, consumer
		change(&s, &c)
		if err := spec.CheckDelivery(s, &c); err == nil {
			t.Errorf("accepted incompatible delivery: %s", name)
		}
	}
}
