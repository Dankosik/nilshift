// Package ingest implements shared transactional webhook intake, conflict
// capture, River attempt-guarded processing, gap verification, and audited
// operator redrive over app.webhook_events and app.webhook_conflicts.
package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/telemetry/otelmetric"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest/schema"
)

// Status classifies the verification result of an incoming webhook delivery.
type Status uint8

const (
	// Supported indicates a verified, subscribed webhook carrying a valid projection to record and process.
	Supported Status = iota + 1
	// Unsubscribed indicates a verified webhook whose event type is ignored with HTTP 200 without database writes.
	Unsubscribed
	// Incompatible indicates a verified, subscribed webhook whose payload cannot be projected; it records conflicts if a receipt exists and responds 503.
	Incompatible
)

// Notice carries the verified webhook identity, event type, occurrence time,
// versioned projection, and classification produced by the provider verifier.
type Notice[T any] struct {
	SourceID, EventID, Type string
	OccurredAt              time.Time
	Version                 int
	Projection              T
	Status                  Status
}

func (n Notice[T]) validEnvelope() bool {
	return n.SourceID != "" && n.EventID != "" && n.Type != "" &&
		(n.Status == Supported || n.Status == Unsubscribed || n.Status == Incompatible)
}

// ErrConfig indicates invalid handler assembly parameters (nil pool/callbacks or non-positive maxBytes).
var ErrConfig = errors.New("webhook_config_invalid")

var receipts = otelmetric.Bind("webhook", func(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter("webhook_receipts_total")
})

func observeReceipt(ctx context.Context, outcome string) {
	label := attribute.String("webhook.outcome", outcome)
	trace.SpanFromContext(ctx).SetAttributes(label)
	if counter, err := receipts(); err == nil {
		counter.Add(ctx, 1, metric.WithAttributes(label))
	}
}

// New verifies intake privileges on pool and returns an HTTP handler that reads
// JSON bodies up to maxBytes, verifies signatures via verify, atomically
// records new Supported receipts with a webhook_v1 River job (reserving
// commitReserve for commit), deduplicates equivalent redeliveries via
// equivalent, and captures non-equivalent redeliveries into
// app.webhook_conflicts while blocking pending receipts. Uncertain commits
// respond via web.OutcomeUnknown; Incompatible or transient errors return 503.
func New[T any](ctx context.Context, pool *pgxpool.Pool, maxBytes int64, commitReserve time.Duration,
	verify func(http.Header, []byte) Notice[T], equivalent func(a, b T) bool,
) (http.Handler, error) {
	writes := postgres.DefaultWriteBudget()
	writes.CommitReserve = commitReserve
	db := writes.Operation(postgres.Observer{Pool: pool})
	if db.Pool == nil || maxBytes <= 0 || verify == nil || equivalent == nil {
		return nil, ErrConfig
	}
	if err := schema.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		outcome := "transport"
		defer func() { observeReceipt(ctx, outcome) }()

		body, ok := web.ReadJSONBody(w, r, maxBytes)
		if !ok {
			return
		}
		n := verify(r.Header, body)
		if !n.validEnvelope() {
			outcome = "invalid"
			web.Problem(w, http.StatusBadRequest)
			return
		}
		if n.Status == Unsubscribed {
			outcome = "ignored"
			w.WriteHeader(http.StatusOK)
			return
		}
		if n.Status == Incompatible || n.Version < 1 || n.OccurredAt.IsZero() {
			n.Status = Incompatible
			n.Version = 0
		}

		fingerprint := sha256.Sum256(body)
		incoming := delivery[T]{Notice: n, hash: fingerprint[:], equivalent: equivalent}
		result, err := incoming.register(ctx, db, client)
		switch {
		case errors.Is(err, postgres.ErrCommitUnknown):
			outcome = "outcome_unknown"
			web.OutcomeUnknown(w)
		case err != nil:
			outcome = "unavailable"
			web.Problem(w, http.StatusServiceUnavailable)
		case n.Status == Incompatible:
			outcome = "incompatible"
			web.Problem(w, http.StatusServiceUnavailable)
		default:
			outcome = result
			w.WriteHeader(http.StatusOK)
		}
	}), nil
}
