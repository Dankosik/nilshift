package telemetry_test

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/telemetry/correlation"
)

func TestOTLPExportMarkerGate(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(384 << 20)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })
	logs := captureGlobals(t)

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")
	start, err := telemetry.Prepare("invitations", telemetry.Config{
		Enabled:              true,
		Endpoint:             endpoint,
		CAFile:               caFile,
		SampleRatio:          1,
		ExportIntervalMillis: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(caFile); err != nil {
		t.Fatal(err)
	}
	tel, err := start(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })

	const (
		traceID       = "4bf92f3577b34da6a3ce929d0e0e4736"
		baggageMarker = "baggage-secret-marker"
		errorMarker   = "raw-error-secret-marker"
		opRef         = "0123456789abcdef"
	)

	carrier := propagation.MapCarrier{
		"traceparent": "00-" + traceID + "-00f067aa0ba902b7-01",
		"baggage":     "secret=" + baggageMarker,
	}
	extracted := otel.GetTextMapPropagator().Extract(t.Context(), carrier)
	if got := baggage.FromContext(extracted).String(); got != "" {
		t.Fatalf("propagator extracted baggage: %q", got)
	}
	if sc := trace.SpanContextFromContext(extracted); sc.TraceID().String() != traceID {
		t.Fatalf("extracted trace = %s, want %s", sc.TraceID(), traceID)
	}

	spanCtx, span := otel.Tracer("telemetry-test").Start(extracted, "telemetry.write",
		trace.WithAttributes(attribute.String("operation.ref", opRef)),
	)
	counter, err := otel.Meter("telemetry-test").Int64Counter("telemetry_test_ops_total")
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(spanCtx, 1)
	const durationName = "http.server.request.duration"
	duration, err := otel.Meter("telemetry-test").Float64Histogram(durationName)
	if err != nil {
		t.Fatal(err)
	}
	duration.Record(t.Context(), 0.012, metric.WithAttributes(
		attribute.String("http.route", "/items/{id}"),
		attribute.String("request.id", "private-request"),
	))
	logCtx := correlation.WithOperationRef(spanCtx, opRef)
	slog.InfoContext(logCtx, "telemetry_check", slog.String("phase", "write"))
	otel.Handle(errors.New("raw failure: " + errorMarker))
	span.End()

	if err := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second); err != nil {
		t.Fatalf("telemetry shutdown failed: %v", err)
	}
	if err := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second); err != nil {
		t.Fatalf("repeated telemetry shutdown failed: %v", err)
	}

	traceReqs, metricReqs := unmarshalOTLP(t, captured)
	if len(traceReqs) == 0 || len(metricReqs) == 0 {
		t.Fatalf("expected exported OTLP traces (%d) and metrics (%d)", len(traceReqs), len(metricReqs))
	}

	var spanNames []string
	var combined strings.Builder
	logOut := logs.String()
	combined.WriteString(logOut)
	for _, req := range traceReqs {
		combined.WriteString(req.String())
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					spanNames = append(spanNames, sp.GetName())
				}
			}
		}
	}
	metricNames := map[string]bool{}
	var durations []*metricspb.HistogramDataPoint
	for _, req := range metricReqs {
		combined.WriteString(req.String())
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					metricNames[m.GetName()] = true
					if m.GetName() == durationName {
						durations = append(durations, m.GetHistogram().GetDataPoints()...)
					}
				}
			}
		}
	}
	if len(spanNames) != 1 || spanNames[0] != "telemetry.write" {
		t.Fatalf("exported spans = %v, want [telemetry.write]", spanNames)
	}
	if !metricNames["telemetry_test_ops_total"] || len(durations) == 0 {
		t.Fatalf("missing exported counter or duration (got %v)", metricNames)
	}
	for _, want := range []string{
		"go.memory.used",
		"go.memory.limit",
		"go.cpu.time",
		"go.goroutine.count",
		"go.processor.limit",
		"go.schedule.duration",
		"go_memory_heap_live_bytes",
		"go_gc_limiter_last_enabled_cycle",
	} {
		if !metricNames[want] {
			t.Fatalf("OTLP export missing runtime metric %q (got %v)", want, metricNames)
		}
	}
	for _, point := range durations {
		attrs := point.GetAttributes()
		if len(attrs) != 1 || attrs[0].GetKey() != "http.route" || attrs[0].GetValue().GetStringValue() != "/items/{id}" {
			t.Fatalf("unexpected exported duration attributes: %v", attrs)
		}
		if !slices.Contains(point.GetExplicitBounds(), 0.025) {
			t.Fatalf("missing 25ms export boundary: %v", point.GetExplicitBounds())
		}
	}
	if !strings.Contains(logOut, `"phase":"write"`) || !strings.Contains(logOut, `"op_ref":"`+opRef+`"`) || !strings.Contains(logOut, `"trace_id":"`+traceID+`"`) || !strings.Contains(logOut, `"telemetry SDK reported an issue"`) {
		t.Fatalf("expected safe structured fields in logs: %s", logOut)
	}
	all := combined.String()
	for _, secret := range []string{baggageMarker, errorMarker} {
		if strings.Contains(all, secret) {
			t.Fatalf("exported telemetry or logs leaked %q", secret)
		}
	}
}

func TestOTLPExportOmitsPanicValue(t *testing.T) {
	saveGlobals(t)
	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	tel, err := telemetry.Start(t.Context(), "finance", telemetry.Config{
		Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "https://"), CAFile: caFile, SampleRatio: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	const marker = "private-panic-marker"
	var caught any
	func() {
		defer func() { caught = recover() }()
		_, span := correlation.StartAttempt(t.Context(), correlation.Attempt{Scope: "finance", Name: "finance.request"})
		defer span.End()
		span.AddEvent("request.accepted")
		panic(marker)
	}()
	if err := tel.Shutdown(t.Context(), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if caught != marker {
		t.Fatal("outer handler did not recover the original panic")
	}

	requests, _ := unmarshalOTLP(t, captured)
	var spans []*tracepb.Span
	for _, req := range requests {
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				spans = append(spans, ss.GetSpans()...)
			}
		}
	}
	if len(spans) != 1 || spans[0].GetName() != "finance.request" {
		t.Fatal("expected one exported finance.request span")
	}
	span := spans[0]
	if !slices.ContainsFunc(span.GetEvents(), func(e *tracepb.Span_Event) bool { return e.GetName() == "request.accepted" }) {
		t.Fatal("missing explicit request event")
	}
	if strings.Contains(span.String(), marker) {
		t.Fatal("panic value reached the OTLP span")
	}
}

func TestOTLPAcceptedTraceWarningIsRedacted(t *testing.T) {
	logs := captureGlobals(t)
	const warning = "collector-warning-secret"
	response, err := proto.Marshal(&coltracepb.ExportTraceServiceResponse{
		PartialSuccess: &coltracepb.ExportTracePartialSuccess{ErrorMessage: warning},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/traces" {
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(response)
		}
	}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "https://"), CAFile: writeCertPEM(t, srv.Certificate()), SampleRatio: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("telemetry-test").Start(t.Context(), "accepted.span")
	span.End()
	if err := tel.Shutdown(t.Context(), time.Second); err != nil {
		t.Fatalf("collector accepted the trace with a warning: %v", err)
	}
	logOut := logs.String()
	if strings.Contains(logOut, warning) || !strings.Contains(logOut, `"level":"WARN","msg":"telemetry SDK reported an issue"`) {
		t.Fatalf("expected a redacted SDK warning, got %q", logOut)
	}
}

func TestOTLPExportAssignsDistinctOpaqueInstanceIDs(t *testing.T) {
	saveGlobals(t)

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")

	runReplica := func() {
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled:              true,
			Endpoint:             endpoint,
			CAFile:               caFile,
			SampleRatio:          1,
			ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })
		emitSampleTelemetry(t, "replica.ping", "replica_ticks_total")
		if err := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	runReplica()
	runReplica()

	traceIDs, metricIDs := resourceInstanceIDs(t, captured, "invitations")
	if len(traceIDs) != 2 || len(metricIDs) != 2 {
		t.Fatalf("expected 2 distinct service.instance.id values across replicas, got traces=%v metrics=%v", traceIDs, metricIDs)
	}
	host, _ := os.Hostname()
	for id := range metricIDs {
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil() || parsed.String() != id || parsed[6]>>4 != 4 || parsed[8]>>6 != 2 || !traceIDs[id] {
			t.Fatalf("invalid or mismatched service.instance.id %q (traces=%v)", id, traceIDs)
		}
		if host != "" && strings.Contains(id, strings.ToLower(host)) {
			t.Fatalf("service.instance.id %q leaked hostname %q", id, host)
		}
	}
}

func TestOTLPRefusesInheritedExporterSettings(t *testing.T) {
	const canary = "inherited-collector-secret"
	for _, tc := range []struct{ name, key, value string }{
		{"stale_ca", "OTEL_EXPORTER_OTLP_CERTIFICATE", filepath.Join(t.TempDir(), canary+".pem")},
		{"http_endpoint", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://" + canary + ".example:4318/private"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureGlobals(t)
			t.Setenv(tc.key, tc.value)
			srv, caFile, _ := newTLSCollector(t, http.StatusOK)
			tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
				Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "https://"), CAFile: caFile, SampleRatio: 1,
			})
			if tel != nil {
				_ = tel.Shutdown(context.WithoutCancel(t.Context()), time.Second)
				t.Fatal("started telemetry with inherited exporter settings")
			}
			want := configerr.Detail{Component: "telemetry", Field: "ExporterEnvironment", Reason: "conflict"}
			if detail, ok := configerr.Details(err); !errors.Is(err, telemetry.ErrConfig) || !ok || detail != want {
				t.Fatalf("expected safe exporter environment conflict, got %v", err)
			}
			if strings.Contains(err.Error()+logs.String(), canary) {
				t.Fatalf("inherited value leaked: err=%q logs=%q", err, logs.String())
			}
			disabled, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{})
			if err != nil {
				t.Fatalf("inherited exporter settings affected disabled telemetry: %v", err)
			}
			if err := disabled.Shutdown(t.Context(), time.Second); err != nil {
				t.Fatal(err)
			}
		})
	}
}
