package relay_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/jetstream"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/messaging/outbox/relay"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRelayWorkerGuardsAndTracePropagation(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	binding := event.Subject("meters.reading.v1")
	const id = "019b9523-d718-7871-9e50-8abedb47bcb7"
	o := event.Occurrence{Entity: "meter", Revision: 1, OccurredAt: time.Now()}
	m, err := binding.Encode(id, o, []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	pub := outbox.PublishEvent{Stream: "METERS", EventID: id, Data: m.Data}
	noopVerify := func(context.Context, *pgxpool.Pool, outbox.Publication) error { return nil }

	t.Run("incomplete_worker_returns_config_error", func(t *testing.T) {
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		failVerify := func(context.Context, *pgxpool.Pool, outbox.Publication) error {
			t.Fatal("Verify ran on incomplete worker")
			return nil
		}
		failPublish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			t.Fatal("Publish ran on incomplete worker")
			return nil, nil
		}
		for _, w := range []*relay.Worker{
			nil,
			{Verify: failVerify, Publish: failPublish},
			{Pool: pool, Publish: failPublish},
			{Pool: pool, Verify: failVerify},
		} {
			wantErr := w.ValidateWorker()
			if wantErr == nil {
				t.Fatalf("incomplete worker %+v ValidateWorker() = nil, want error", w)
			}
			if err := w.Work(t.Context(), job); !errors.Is(err, wantErr) {
				t.Fatalf("incomplete worker %+v Work() = %v, want %v", w, err, wantErr)
			}
		}
	})

	t.Run("pre_canceled_context_skips_verify_and_publish", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Pool: pool,
			Verify: func(context.Context, *pgxpool.Pool, outbox.Publication) error {
				t.Fatal("Verify ran on canceled context")
				return nil
			},
			Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
				t.Fatal("Publish ran on canceled context")
				return nil, nil
			},
		}
		if err := w.Work(ctx, job); !errors.Is(err, context.Canceled) {
			t.Fatalf("Work(canceled) = %v, want context.Canceled", err)
		}
	})

	for _, tc := range []struct {
		name string
		job  *river.Job[outbox.PublishEvent]
	}{
		{
			name: "wrong_queue_cancels_before_verify",
			job:  &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: "default"}, Args: pub},
		},
		{
			name: "corrupt_args_cancels_before_verify",
			job:  &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: outbox.PublishEvent{Stream: "METERS", EventID: id, Data: []byte{255}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := relay.Worker{
				Pool: pool,
				Verify: func(context.Context, *pgxpool.Pool, outbox.Publication) error {
					t.Fatal("Verify ran on malformed job")
					return nil
				},
				Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
					t.Fatal("Publish ran on malformed job")
					return nil, nil
				},
			}
			err := w.Work(t.Context(), tc.job)
			stop, terminal := errors.AsType[*river.JobCancelError](err)
			if !terminal || !errors.Is(stop.Unwrap(), relay.ErrMismatch) {
				t.Fatalf("Work(%s) = %v, want JobCancel(ErrMismatch)", tc.name, err)
			}
		})
	}

	t.Run("propagates_active_traceparent_header", func(t *testing.T) {
		recorder := oteltest.RecordSpans(t)
		ctx, parentSpan := otel.Tracer("test").Start(t.Context(), "parent")
		defer parentSpan.End()
		var gotTraceparent string
		w := relay.Worker{
			Pool:   pool,
			Verify: noopVerify,
			Publish: func(_ context.Context, _ string, msg *nats.Msg) (*js.PubAck, error) {
				gotTraceparent = msg.Header.Get("traceparent")
				return nil, js.ErrNoStreamResponse
			},
		}
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		if err := w.Work(ctx, job); !errors.Is(err, relay.ErrUnavailable) {
			t.Fatalf("Work = %v, want ErrUnavailable", err)
		}
		spans := recorder.Ended()
		if len(spans) != 1 {
			t.Fatalf("recorded %d ended spans, want 1", len(spans))
		}
		traceID := parentSpan.SpanContext().TraceID().String()
		childSpanID := spans[0].SpanContext().SpanID().String()
		wantTraceparent := "00-" + traceID + "-" + childSpanID + "-01"
		if gotTraceparent != wantTraceparent {
			t.Fatalf("traceparent = %q, want %q", gotTraceparent, wantTraceparent)
		}
	})
}

func TestRelayRefusesUnconfirmedOrUnauthorizedPublication(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	binding := event.Subject("meters.reading.v1")
	const id = "019b9523-d718-7871-9e50-8abedb47bcb7"
	o := event.Occurrence{Entity: "meter", Revision: 1, OccurredAt: time.Now()}
	m, err := binding.Encode(id, o, []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	pub := outbox.PublishEvent{Stream: "METERS", EventID: id, Data: m.Data}
	t.Run("interrupted authorization", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Pool: pool,
			Verify: func(ctx context.Context, _ *pgxpool.Pool, _ outbox.Publication) error {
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
		job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
		w := relay.Worker{
			Pool: pool,
			Verify: func(context.Context, *pgxpool.Pool, outbox.Publication) error {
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
		name     string
		refusal  error
		terminal bool
		cancel   bool
		ack      *js.PubAck
		err      error
		want     error
		reason   string
	}{
		{name: "transient", refusal: errors.New("private marker"), want: relay.ErrRead, reason: "publication_read"},
		{name: "read failure during cancellation", refusal: errors.New("private marker"), cancel: true, want: relay.ErrRead, reason: "publication_read"},
		{name: "no evidence", refusal: fmt.Errorf("private marker: %w", pgx.ErrNoRows), terminal: true, want: relay.ErrMissing, reason: "publication_missing"},
		{name: "mismatch", refusal: outbox.ErrInvalid, terminal: true, want: relay.ErrMismatch, reason: "publication_mismatch"},
		{name: "invalid payload", refusal: event.ErrInvalid, terminal: true, want: relay.ErrMismatch, reason: "publication_mismatch"},
		{name: "unsupported contract", refusal: event.ErrUnsupported, terminal: true, want: relay.ErrMismatch, reason: "publication_mismatch"},
		{name: "mismatch during cancellation", refusal: outbox.ErrInvalid, terminal: true, cancel: true, want: relay.ErrMismatch, reason: "publication_mismatch"},
		{name: "missing", want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "wrong stream", ack: &js.PubAck{Stream: "NEXT", Sequence: 1}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "zero sequence", ack: &js.PubAck{Stream: "METERS", Duplicate: true}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "uncertain", ack: &js.PubAck{Stream: "METERS", Sequence: 1}, err: errors.New("private marker"), want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "rejected", err: &js.APIError{Code: 400, ErrorCode: 10060}, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "rejected_upper_4xx", err: &js.APIError{Code: 499, ErrorCode: 10060}, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "api_3xx_unconfirmed", err: &js.APIError{Code: 399, ErrorCode: 10060}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "api_4xx_zero_error_code", err: &js.APIError{Code: 400, ErrorCode: 0}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "stream error", err: &js.APIError{Code: 500, ErrorCode: 10051}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "payload exceeds broker limit", err: nats.ErrMaxPayload, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "wrapped rejection", err: fmt.Errorf("private marker: %w", &js.APIError{Code: 400, ErrorCode: 10060}), want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "unavailable", err: js.ErrNoStreamResponse, want: relay.ErrUnavailable, reason: "publication_unavailable"},
		{name: "reconnect_buffer_exceeded", err: nats.ErrReconnectBufExceeded, want: relay.ErrUnavailable, reason: "publication_unavailable"},
		{name: "cancelled in publisher", err: context.Canceled, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "deadline", err: context.DeadlineExceeded, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := oteltest.RecordSpans(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			job := &river.Job[outbox.PublishEvent]{JobRow: &rivertype.JobRow{ID: 2, Queue: outbox.Queue}, Args: pub}
			var sends int
			w := relay.Worker{
				Pool: pool,
				Verify: func(_ context.Context, db *pgxpool.Pool, stored outbox.Publication) error {
					if tc.cancel {
						cancel()
					}
					if db != pool || stored.Ref.JobID != 2 || stored.ID != pub.EventID {
						t.Fatal("verifier received another job or pool")
					}
					return tc.refusal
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
			if tc.refusal != nil {
				count = 0
			}
			err := w.Work(ctx, job)
			stop, terminal := errors.AsType[*river.JobCancelError](err)
			if terminal != tc.terminal {
				t.Fatalf("unexpected retry decision for %v", err)
			}
			if terminal {
				err = stop.Unwrap()
			}
			if !errors.Is(err, tc.want) || err.Error() != tc.reason || sends != count {
				t.Fatalf("got %v after %d sends, want %v (%q) after %d", err, sends, tc.want, tc.reason, count)
			}
			spans := recorder.Ended()
			if len(spans) != count {
				t.Fatalf("got %d publication spans for %d sends", len(spans), count)
			}
			for _, span := range spans {
				if got := span.Status(); got.Code != codes.Error || got.Description != tc.reason {
					t.Fatalf("publish status = %v, want error %q", got, tc.reason)
				}
			}
		})
	}
}

var (
	_ jobs.ReasonError = relay.ErrMissing
	_ jobs.ReasonError = relay.ErrMismatch
	_ jobs.ReasonError = relay.ErrRead
	_ jobs.ReasonError = relay.ErrUnavailable
	_ jobs.ReasonError = relay.ErrRejected
	_ jobs.ReasonError = relay.ErrUnconfirmed
)

func TestIncompleteRelayRefusedBeforeStartup(t *testing.T) {
	t.Parallel()
	pool := postgrestest.ClosedPool(t)
	registry := jobs.NewRegistry()
	jobs.RegisterWorker(registry, 1, &relay.Worker{
		Pool:   pool,
		Verify: func(context.Context, *pgxpool.Pool, outbox.Publication) error { return nil },
	})
	if err := registry.Validate(); !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid reason=invalid_worker" {
		t.Errorf("incomplete relay accepted at startup: %v", err)
	}
}

func TestRelayCommandFailureReason(t *testing.T) {
	t.Parallel()
	cmd := (relay.Setup{Owner: "orders", ServiceName: "orders-relay"}).Command("orders-relay.yaml")
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{name: "drain_timeout", err: jobs.ErrDrainTimeout, want: jobs.ErrDrainTimeout.Error()},
		{name: "cleanup_jetstream_drain", err: errors.Join(proc.ErrCleanup, jetstream.ErrDrain), want: jetstream.ErrDrain.Error()},
		{name: "cleanup_other", err: proc.ErrCleanup, want: proc.ErrCleanup.Error()},
		{name: "jetstream_consumer", err: jetstream.ErrConsumer, want: jetstream.ErrConsumer.Error()},
		{name: "jetstream_permission", err: jetstream.ErrPermission, want: jetstream.ErrPermission.Error()},
		{name: "jetstream_unavailable", err: jetstream.ErrUnavailable, want: jetstream.ErrUnavailable.Error()},
		{name: "jetstream_drain", err: jetstream.ErrDrain, want: jetstream.ErrDrain.Error()},
		{name: "unknown", err: errors.New("private-secret-marker"), want: jobs.ErrStartup.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := cmd.FailureReason(tc.err); got != tc.want {
				t.Fatalf("FailureReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
