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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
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

func (s Status) valid() bool {
	return s == Supported || s == Unsubscribed || s == Incompatible
}

// Notice carries the verified webhook identity, event type, occurrence time,
// versioned projection, and classification produced by the provider verifier.
type Notice[T any] struct {
	SourceID   string
	EventID    string
	Type       string
	OccurredAt time.Time
	Version    int
	Projection T
	Status     Status
}

func (n Notice[T]) validEnvelope() bool {
	return n.SourceID != "" && n.EventID != "" && n.Type != "" && n.Status.valid()
}

func (n Notice[T]) normalize() Notice[T] {
	if n.Status == Unsubscribed {
		return n
	}
	if n.Status == Incompatible || n.Version < 1 || n.OccurredAt.IsZero() {
		n.Status = Incompatible
		n.Version = 0
	}
	return n
}

// Config configures a transactional HTTP webhook intake handler created by New.
// All fields are required; the zero value is rejected with ErrConfig.
type Config[T any] struct {
	// MaxBytes bounds the incoming JSON request body size in bytes.
	MaxBytes int64
	// CommitReserve reserves database commit and response headroom within the write budget.
	CommitReserve time.Duration
	// Verify validates request headers and raw body bytes and classifies the event.
	Verify func(http.Header, []byte) Notice[T]
	// Equivalent reports whether two same-version projections represent the same event.
	Equivalent func(a, b T) bool
}

func (c Config[T]) valid() bool {
	return c.MaxBytes > 0 && c.Verify != nil && c.Equivalent != nil
}

// ErrConfig indicates invalid handler assembly parameters (nil pool/callbacks, invalid budget, or non-positive maxBytes).
var ErrConfig = errors.New("webhook_config_invalid")

type receiptOutcome string

const (
	outcomeTransport      receiptOutcome = "transport"
	outcomeInvalid        receiptOutcome = "invalid"
	outcomeIgnored        receiptOutcome = "ignored"
	outcomeAccepted       receiptOutcome = "accepted"
	outcomeDuplicate      receiptOutcome = "duplicate"
	outcomeConflict       receiptOutcome = "conflict"
	outcomeConflictRepeat receiptOutcome = "conflict_repeat"
	outcomeIncompatible   receiptOutcome = "incompatible"
	outcomeUnknown        receiptOutcome = "outcome_unknown"
	outcomeUnavailable    receiptOutcome = "unavailable"
)

var receipts = otelmetric.Bind("webhook", func(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter("webhook_receipts_total")
})

func observeReceipt(ctx context.Context, outcome receiptOutcome) {
	label := attribute.String("webhook.outcome", string(outcome))
	trace.SpanFromContext(ctx).SetAttributes(label)
	if counter, err := receipts(); err == nil {
		counter.Add(ctx, 1, metric.WithAttributes(label))
	}
}

// New verifies intake privileges on pool and returns an HTTP handler that reads
// JSON bodies up to cfg.MaxBytes, verifies signatures via cfg.Verify, atomically
// records new Supported receipts with a webhook_v1 River job (reserving
// cfg.CommitReserve for commit), deduplicates equivalent redeliveries via
// cfg.Equivalent, and captures non-equivalent redeliveries into
// app.webhook_conflicts while blocking pending receipts. Uncertain commits
// respond via web.OutcomeUnknown; Incompatible or transient errors return 503.
func New[T any](ctx context.Context, pool *pgxpool.Pool, cfg Config[T]) (http.Handler, error) {
	writes := postgres.DefaultWriteBudget()
	writes.CommitReserve = cfg.CommitReserve
	if pool == nil || !cfg.valid() || writes.Validate() != nil {
		return nil, ErrConfig
	}
	if err := schema.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	inserter, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	return &intakeHandler[T]{
		db:         writes.Operation(postgres.Observer{Pool: pool}),
		inserter:   inserter,
		maxBytes:   cfg.MaxBytes,
		verify:     cfg.Verify,
		equivalent: cfg.Equivalent,
	}, nil
}

type intakeHandler[T any] struct {
	db         postgres.Operation
	inserter   *river.Client[pgx.Tx]
	maxBytes   int64
	verify     func(http.Header, []byte) Notice[T]
	equivalent func(a, b T) bool
}

func (h *intakeHandler[T]) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	outcome := outcomeTransport
	defer func() { observeReceipt(ctx, outcome) }()

	body, ok := web.ReadJSONBody(w, r, h.maxBytes)
	if !ok {
		return
	}
	notice := h.verify(r.Header, body)
	if !notice.validEnvelope() {
		outcome = outcomeInvalid
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if notice.Status == Unsubscribed {
		outcome = outcomeIgnored
		w.WriteHeader(http.StatusOK)
		return
	}
	notice = notice.normalize()

	fingerprint := sha256.Sum256(body)
	incoming := delivery[T]{
		Notice:     notice,
		hash:       fingerprint[:],
		equivalent: h.equivalent,
	}
	result, err := incoming.register(ctx, h.db, h.inserter)
	outcome = writeIntakeResponse(w, notice.Status, result, err)
}

func writeIntakeResponse(w http.ResponseWriter, status Status, result receiptOutcome, err error) receiptOutcome {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		web.OutcomeUnknown(w)
		return outcomeUnknown
	case err != nil:
		web.Problem(w, http.StatusServiceUnavailable)
		return outcomeUnavailable
	case status == Incompatible:
		web.Problem(w, http.StatusServiceUnavailable)
		return outcomeIncompatible
	default:
		w.WriteHeader(http.StatusOK)
		return result
	}
}
