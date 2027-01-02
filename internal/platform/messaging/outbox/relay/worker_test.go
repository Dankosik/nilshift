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
		{name: "stream error", err: &js.APIError{Code: 500, ErrorCode: 10051}, want: relay.ErrUnconfirmed, reason: "publication_unconfirmed"},
		{name: "payload exceeds broker limit", err: nats.ErrMaxPayload, want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "wrapped rejection", err: fmt.Errorf("private marker: %w", &js.APIError{Code: 400, ErrorCode: 10060}), want: relay.ErrRejected, reason: "publication_rejected"},
		{name: "unavailable", err: js.ErrNoStreamResponse, want: relay.ErrUnavailable, reason: "publication_unavailable"},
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
			if got := cmd.FailureReason(tc.err); got != tc.want {
				t.Fatalf("FailureReason(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}
}
