//go:build integration

package webhook_test

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	sdk "github.com/stripe/stripe-go/v87"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/ingest"
	"example.com/backend/internal/platform/webhook/stripe"
	"example.com/backend/internal/platform/webhook/svix"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

const (
	secret = "whsec_test_only_ingest"
	body   = `{"id":"evt_probe","object":"v2.core.event","type":"v1.payment_intent.processing","created":"2026-03-09T13:00:28.435Z","livemode":false,"related_object":{"type":"payment_intent","id":"pi_123"},"extra":"private_canary"}`
	limit  = 1024
)

func handler(t *testing.T, pool *pgxpool.Pool, account string) (http.Handler, error) {
	t.Helper()
	path := t.TempDir() + "/secret"
	check(t, os.WriteFile(path, []byte(secret), 0o600))
	v, err := stripe.New(stripe.Config{Source: stripe.Source{AccountID: account, Scope: "probe"}, SecretFiles: []string{path}})
	check(t, err)
	return ingest.New(t.Context(), pool, ingest.Config[stripe.Notice]{
		MaxBytes:      limit,
		CommitReserve: 100 * time.Millisecond,
		Verify: func(h http.Header, b []byte) ingest.Notice[stripe.Notice] {
			event, err := v.Verify(h, b)
			n := ingest.Notice[stripe.Notice]{SourceID: event.Source.ID(), EventID: event.EventID, Type: event.Type, OccurredAt: event.Created, Version: event.Version, Projection: event}
			switch {
			case err == nil:
				n.Status = ingest.Supported
			case errors.Is(err, stripe.ErrUnsubscribed):
				n.Status = ingest.Unsubscribed
			case errors.Is(err, stripe.ErrProjection):
				n.Status = ingest.Incompatible
			default:
				return ingest.Notice[stripe.Notice]{}
			}
			return n
		},
		Equivalent: stripe.Notice.Equivalent,
	})
}

func mounted(t *testing.T, pool *pgxpool.Pool, account string) *httptest.Server {
	t.Helper()
	h, err := handler(t, pool, account)
	check(t, err)
	mux := http.NewServeMux()
	mux.Handle("POST /hooks", h)
	cfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: limit, MaxConcurrent: 8}
	server, err := web.New(web.LocalServer(cfg), mux)
	check(t, err)
	s := httptest.NewServer(server)
	t.Cleanup(s.Close)
	return s
}

func request(ctx context.Context, s *httptest.Server, b string) *http.Request {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+"/hooks", strings.NewReader(b))
	if err != nil {
		panic(err)
	}
	req.Close = true
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Stripe-Signature", signature(b, time.Now()))
	return req
}

func signature(b string, stamp time.Time) string {
	return sdk.GenerateTestSignedPayload(&sdk.UnsignedPayload{Payload: []byte(b), Secret: secret, Timestamp: stamp}).Header
}

func expect(t *testing.T, s *httptest.Server, req *http.Request, status int, code string) {
	t.Helper()
	res, err := s.Client().Do(req)
	check(t, err)
	defer func() { _ = res.Body.Close() }()
	reply, err := io.ReadAll(res.Body)
	check(t, err)
	if res.StatusCode != status || (status == 200 && len(reply) != 0) || (code != "" && (!strings.Contains(string(reply), `"code":"`+code+`"`) || res.Header.Get("Content-Type") != "application/problem+json")) {
		t.Fatalf("got %d %q, want %d %s", res.StatusCode, reply, status, code)
	}
}

func (db database) assert(t *testing.T, query string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.admin.QueryRow(t.Context(), query, args...).Scan(&ok))
	if !ok {
		t.Fatalf("expected %s", query)
	}
}

func (db database) exec(t *testing.T, query string) {
	t.Helper()
	_, err := db.admin.Exec(t.Context(), query)
	check(t, err)
}

func (db database) cleanupExec(t *testing.T, query string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	_, err := db.admin.Exec(ctx, query)
	check(t, err)
}

func (db database) missingEventTime(t *testing.T) {
	db.reset(t)
	key := []byte("test signing key")
	v, err := svix.New("shipments", "whsec_"+base64.StdEncoding.EncodeToString(key))
	check(t, err)
	h, err := ingest.New(t.Context(), db.app, ingest.Config[string]{
		MaxBytes:      limit,
		CommitReserve: 100 * time.Millisecond,
		Verify: func(headers http.Header, b []byte) ingest.Notice[string] {
			id, err := v.Verify(headers, b)
			var event struct {
				Status string    `json:"status"`
				Time   time.Time `json:"occurred_at"`
			}
			if err != nil || json.Unmarshal(b, &event) != nil {
				return ingest.Notice[string]{}
			}
			return ingest.Notice[string]{
				SourceID: id.SourceID, EventID: id.EventID, Type: "shipment", Status: ingest.Supported,
				Version: 1, Projection: event.Status, OccurredAt: event.Time,
			}
		},
		Equivalent: func(a, b string) bool { return a == b },
	})
	check(t, err)
	s := httptest.NewServer(h)
	defer s.Close()
	signed := func(payload string) *http.Request {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.URL, strings.NewReader(payload))
		check(t, err)
		r.Header = svixtest.Headers(key, "event1", time.Now(), []byte(payload))
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	expect(t, s, signed(`{"status":"delivered"}`), 503, "unavailable")
	db.assert(t, empty)
	expect(t, s, signed(`{"status":"delivered","occurred_at":"2026-03-09T13:00:28Z"}`), 200, "")
	db.assert(t, one)
	db.assert(t, `SELECT occurred_at='2026-03-09T13:00:28Z' FROM app.webhook_events`)
}

func (db database) matrix(t *testing.T) {
	spans := oteltest.RecordSpans(t)
	metrics := oteltest.RecordMetrics(t)
	prev := slog.Default()
	var logs strings.Builder
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(prev)

	s := mounted(t, db.app, "acct_a")
	ctx := t.Context()
	missing := request(ctx, s, body)
	missing.Header.Del("Stripe-Signature")
	expect(t, s, missing, 400, "invalid_request")
	expect(t, s, request(ctx, s, "{}"), 400, "invalid_request")
	method := request(ctx, s, body)
	method.Method = http.MethodGet
	expect(t, s, method, 405, "method_not_allowed")
	unsupported := request(ctx, s, body)
	unsupported.Header.Set("Content-Encoding", "gzip")
	expect(t, s, unsupported, 415, "unsupported_media_type")
	expect(t, s, request(ctx, s, strings.Repeat("x", limit+1)), 413, "too_large")
	expect(t, s, request(ctx, s, strings.Replace(body, "pi_123", "wrong", 1)), 503, "unavailable")
	unknown := strings.Replace(body, "v1.payment_intent.processing", "other", 1)
	unsigned := request(ctx, s, unknown)
	unsigned.Header.Del("Stripe-Signature")
	expect(t, s, unsigned, 400, "invalid_request")
	db.exec(t, "REVOKE SELECT ON app.webhook_events FROM hooks_app")
	t.Cleanup(func() { db.cleanupExec(t, "GRANT SELECT ON app.webhook_events TO hooks_app") })
	expect(t, s, request(ctx, s, unknown), 200, "")
	expect(t, s, request(ctx, s, body), 503, "unavailable")
	db.exec(t, "GRANT SELECT ON app.webhook_events TO hooks_app")
	db.assert(t, `SELECT NOT EXISTS(SELECT FROM app.webhook_events) AND NOT EXISTS(SELECT FROM app.river_job)`)
	expect(t, s, request(ctx, s, body), 200, "")
	expect(t, s, request(ctx, s, " "+body), 200, "")
	db.assert(t, `SELECT count(*)=1 AND bool_and(e.state='pending' AND j.kind='webhook_v1'
        AND j.args=jsonb_build_object('receipt_id', e.id)) FROM app.webhook_events e JOIN app.river_job j ON j.id=e.river_job_id`)
	incompatible := strings.NewReplacer("processing", "succeeded", "pi_123", "wrong").Replace(body)
	expect(t, s, request(ctx, s, incompatible), 503, "unavailable")
	db.assert(t, `SELECT e.state='blocked' AND c.event_type='v1.payment_intent.succeeded' AND c.projection IS NULL
        FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id`)
	expect(t, s, request(ctx, s, unknown), 200, "")
	db.assert(t, `SELECT count(*)=1 AND bool_and(c.event_type='v1.payment_intent.succeeded' AND c.resolved_at IS NULL)
        FROM app.webhook_events e JOIN app.webhook_conflicts c ON e.id=c.receipt_id`)

	s.Close()
	var data string
	check(t, db.admin.QueryRow(ctx, `SELECT string_agg(to_jsonb(e)::text || to_jsonb(c)::text || to_jsonb(j)::text,'')
        FROM app.webhook_events e, app.webhook_conflicts c, app.river_job j`).Scan(&data))
	collected := oteltest.CollectMetrics(t, metrics)
	hist, ok := collected["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatal("missing database operation histogram")
	}
	var startup bool
	for _, point := range hist.DataPoints {
		phase, _ := point.Attributes.Value("db.phase")
		outcome, _ := point.Attributes.Value("db.outcome")
		if phase.AsString() == "webhook_access" && outcome.AsString() == "ok" {
			startup = true
		}
		if phase.AsString() == "acquire" && outcome.AsString() == "ok" {
			if minSeconds, defined := point.Min.Value(); !defined || minSeconds < 0.01 {
				t.Errorf("unexpected minimum checkout duration %g", minSeconds)
			}
		}
	}
	if !startup {
		t.Error("missing webhook access check")
	}
	points := oteltest.IntSumPoints(t, collected, "webhook_receipts_total")
	diagnostics := fmt.Sprint(points)
	if !strings.Contains(diagnostics, "incompatible") || strings.Contains(diagnostics, "evt_probe") || len(spans.Ended()) == 0 {
		t.Fatalf("unexpected intake diagnostics: %s", diagnostics)
	}
	for _, span := range spans.Ended() {
		_, _ = fmt.Fprint(&logs, span.Attributes(), span.Events(), span.Status())
	}
	for _, canary := range []string{"private_canary", secret, "v1="} {
		if strings.Contains(data+diagnostics+logs.String(), canary) {
			t.Error("raw provider data escaped intake")
		}
	}
}
