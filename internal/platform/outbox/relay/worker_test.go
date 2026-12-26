package relay_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRelayRefusesUnconfirmedOrUnauthorizedPublication(t *testing.T) {
	binding := event.Binding{Subject: "meters.reading.v1", Source: "urn:meters", Type: "reading.v1", Schema: "urn:reading:v1"}
	m, err := binding.Encode("019b9523-d718-7871-9e50-8abedb47bcb7", "meter", 1, time.Now(), []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("METERS", m)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("first publish and retry with a different active trace", func(t *testing.T) {
		spans := oteltest.RecordSpans(t)
		ctx, attempt := otel.Tracer("jobs").Start(t.Context(), "river.attempt")
		defer attempt.End()
		traced := pub
		traced.ApprovedTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		var propagated string
		w := relay.Worker{Publish: func(_ context.Context, _ string, msg *nats.Msg) (*js.PubAck, error) {
			propagated = msg.Header["traceparent"][0]
			return nil, jetstream.ErrUnavailable
		}}
		for _, number := range []int{1, 2} {
			job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{Attempt: number, Queue: outbox.Queue}, Args: traced}
			if err := w.Work(ctx, job); !errors.Is(err, relay.ErrUnavailable) {
				t.Fatal(err)
			}
			wantParent := correlation.ParseTraceparent(traced.ApprovedTraceparent)
			if number == 2 {
				wantParent = attempt.SpanContext()
			}
			ended := spans.Ended()
			if len(ended) != number || ended[number-1].Parent().SpanID() != wantParent.SpanID() ||
				correlation.ParseTraceparent(propagated).SpanID() != ended[number-1].SpanContext().SpanID() {
				t.Fatalf("attempt %d lost the publication parent or propagated the wrong span", number)
			}
		}
	})
	t.Run("interrupted authorization", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Authorize: func(ctx context.Context, _ int64, _ outbox.PublishEventV1) error {
				cancel()
				return ctx.Err()
			},
			Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
				t.Fatal("publisher entered during interrupted authorization")
				return nil, nil
			},
		}
		if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) {
			t.Fatalf("interrupted authorization returned %v", err)
		}
	})
	t.Run("cancelled after authorization", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Authorize: func(context.Context, int64, outbox.PublishEventV1) error {
				cancel()
				return nil
			},
			Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
				t.Fatal("publisher entered after cancellation")
				return nil, nil
			},
		}
		if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled before publish: %v", err)
		}
	})
	for _, tc := range []struct {
		name   string
		revoke bool
		cancel bool
		ack    *js.PubAck
		err    error
		want   error
		reason string
	}{
		{name: "revoked", revoke: true, want: relay.ErrNotAuthorized, reason: "publication_not_authorized"},
		{name: "revoked during cancellation", revoke: true, cancel: true, want: relay.ErrNotAuthorized, reason: "publication_not_authorized"},
		{name: "missing", want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "wrong stream", ack: &js.PubAck{Stream: "NEXT", Sequence: 1}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "zero sequence", ack: &js.PubAck{Stream: "METERS", Duplicate: true}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "uncertain", ack: &js.PubAck{Stream: "METERS", Sequence: 1}, err: errors.New("private marker"), want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "rejected", err: jetstream.ErrRejected, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "wrapped rejection", err: fmt.Errorf("private marker: %w", jetstream.ErrRejected), want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "unavailable", err: jetstream.ErrUnavailable, want: relay.ErrUnavailable, reason: "publication_unavailable"},
		{name: "cancelled in publisher", err: context.Canceled, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "deadline", err: context.DeadlineExceeded, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "multiple errors", err: errors.Join(jetstream.ErrRejected, errors.New("private marker")), want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
			var sends int
			w := relay.Worker{
				Authorize: func(_ context.Context, id int64, stored outbox.PublishEventV1) error {
					if tc.cancel {
						cancel()
					}
					if tc.revoke || id != 2 || stored.BindingDigest() != pub.BindingDigest() {
						return errors.New("private marker")
					}
					return nil
				},
				Publish: func(ctx context.Context, destination string, msg *nats.Msg) (*js.PubAck, error) {
					sends++
					if _, ok := ctx.Deadline(); !ok || destination != "METERS" || msg.Subject != m.Subject ||
						msg.Header.Get("Nats-Msg-Id") != pub.EventID || !bytes.Equal(msg.Data, m.Data) {
						t.Fatal("unbounded attempt or publication changed")
					}
					return tc.ack, tc.err
				},
			}
			count := 1
			if tc.revoke {
				count = 0
			}
			if err := w.Work(ctx, job); !errors.Is(err, tc.want) || err.Error() != tc.reason || sends != count {
				t.Fatalf("got %v after %d sends, want %v (%q) after %d", err, sends, tc.want, tc.reason, count)
			}
		})
	}
}

var (
	_ jobs.ReasonError = relay.ErrNotAuthorized
	_ jobs.ReasonError = relay.ErrUnavailable
	_ jobs.ReasonError = relay.ErrRejected
	_ jobs.ReasonError = relay.ErrUnconfirmed
)

func TestIncompleteRelayRefusedBeforeStartup(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	registry := jobs.NewRegistry()
	jobs.Register(registry, outbox.Queue, 1, &relay.Worker{
		Authorize: func(context.Context, int64, outbox.PublishEventV1) error { return nil },
	})
	if err := jobs.Run(t.Context(), pool, registry); !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid" {
		t.Errorf("incomplete relay accepted at startup: %v", err)
	}
}

func TestRelayWorksWithoutOptionalAuthorize(t *testing.T) {
	binding := event.Binding{Subject: "meters.reading.v1", Source: "urn:meters", Type: "reading.v1", Schema: "urn:reading:v1"}
	m, err := binding.Encode("019b9523-d718-7871-9e50-8abedb47bcb7", "meter", 1, time.Now(), []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("METERS", m)
	if err != nil {
		t.Fatal(err)
	}
	job := &river.Job[outbox.PublishEventV1]{JobRow: &rivertype.JobRow{ID: 3, Queue: outbox.Queue}, Args: pub}
	called := 0
	w := relay.Worker{
		Publish: func(_ context.Context, dst string, _ *nats.Msg) (*js.PubAck, error) {
			called++
			return &js.PubAck{Stream: dst, Sequence: 1}, nil
		},
	}
	if err := w.ValidateWorker(); err != nil {
		t.Fatalf("ValidateWorker without Authorize = %v, want nil", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) || called != 0 {
		t.Fatalf("Work with cancellation and no Authorize returned %v after %d publishes", err, called)
	}
	_ = w.Work(t.Context(), job)
	if called != 1 {
		t.Fatalf("Publish called %d times without Authorize, want 1", called)
	}
}
