package ingest

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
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

type Status uint8

const (
	AccessSQL       = schema.AccessSQL
	WorkerAccessSQL = schema.WorkerAccessSQL
)

const (
	Supported Status = iota + 1
	Unsubscribed
	Incompatible
)

type Notice[T any] struct {
	SourceID, EventID, Type string
	OccurredAt              time.Time
	Version                 int
	Projection              T
	Status                  Status
}

var ErrConfig = errors.New("webhook_config_invalid")

var receipts = otelmetric.Bind("webhook", func(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter("webhook_receipts_total")
})

func New[T any](ctx context.Context, pool *pgxpool.Pool, maxBytes int64, commitReserve time.Duration,
	verify func(http.Header, []byte) Notice[T], equivalent func(a, b T) bool,
) (http.Handler, error) {
	if pool == nil || maxBytes <= 0 || commitReserve <= 0 || verify == nil || equivalent == nil {
		return nil, ErrConfig
	}
	if err := schema.CheckAccess(ctx, pool); err != nil {
		return nil, err
	}
	client, err := enqueue.NewInserter()
	if err != nil {
		return nil, err
	}
	db := postgres.Operation{Pool: pool, CommitReserve: commitReserve, AcquireTimeout: pool.Config().ConnConfig.ConnectTimeout}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		outcome := "transport"
		defer func() {
			label := attribute.String("webhook.outcome", outcome)
			trace.SpanFromContext(ctx).SetAttributes(label)
			if counter, err := receipts(); err == nil {
				counter.Add(ctx, 1, metric.WithAttributes(label))
			}
		}()
		body, ok := web.ReadJSONBody(w, r, maxBytes)
		if !ok {
			return
		}
		n := verify(r.Header, body)
		switch {
		case n.Status == Incompatible:
			outcome = "incompatible"
			web.Problem(w, http.StatusServiceUnavailable)
			return
		case n.SourceID == "" || n.EventID == "" || n.Type == "" || (n.Status != Supported && n.Status != Unsubscribed):
			outcome = "invalid"
			web.Problem(w, http.StatusBadRequest)
			return
		case n.Status == Supported && (n.Version < 1 || n.OccurredAt.IsZero()):
			outcome = "incompatible"
			web.Problem(w, http.StatusServiceUnavailable)
			return
		}
		fingerprint := sha256.Sum256(body)
		result, err := db.Write(ctx, nil, func(ctx context.Context, tx pgx.Tx) (string, bool, error) {
			return register(ctx, tx, client, n, fingerprint[:], equivalent)
		})
		switch {
		case errors.Is(err, postgres.ErrCommitUnknown):
			outcome = "outcome_unknown"
			web.OutcomeUnknown(w)
		case err != nil:
			outcome = "unavailable"
			web.Problem(w, http.StatusServiceUnavailable)
		default:
			outcome = result
			w.WriteHeader(http.StatusOK)
		}
	}), nil
}
