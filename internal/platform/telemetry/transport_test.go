package telemetry_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/encoding/protowire"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry"
)

func TestOTLPTransportSecurity(t *testing.T) {
	t.Run("rejects_tls12_collector", func(t *testing.T) {
		logs := captureGlobals(t)
		cert, caFile := newLoopbackCert(t)
		var hits atomic.Int32
		srv := newLoopbackTLSServer(t, &tls.Config{
			MinVersion:   tls.VersionTLS12,
			MaxVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		endpoint := strings.TrimPrefix(srv.URL, "https://")
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatal(err)
		}
		emitSampleTelemetry(t, "tls12.span", "tls12_ops_total")
		if err := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second); err == nil {
			t.Fatal("expected shutdown failure against TLS 1.2 collector")
		}
		if got := hits.Load(); got != 0 {
			t.Fatalf("TLS 1.2 collector received %d HTTP requests, want 0", got)
		}
		logOut := logs.String()
		for _, secret := range []string{endpoint, "127.0.0.1", "protocol version"} {
			if strings.Contains(logOut, secret) {
				t.Fatalf("TLS 1.2 rejection leaked %q in logs: %s", secret, logOut)
			}
		}
	})

	t.Run("rejects_plain_http_collector", func(t *testing.T) {
		saveGlobals(t)
		_, caFile := newLoopbackCert(t)
		var hits atomic.Int32
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		srv.Start()
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "http://"), CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatal(err)
		}
		emitSampleTelemetry(t, "http.span", "http_ops_total")
		err = tel.Shutdown(t.Context(), 2*time.Second)
		if got := hits.Load(); got != 0 || err == nil {
			t.Fatalf("plain HTTP collector received %d requests, shutdown error %v", got, err)
		}
	})

	t.Run("does_not_follow_redirects", func(t *testing.T) {
		saveGlobals(t)
		cert, caFile := newLoopbackCert(t)
		var targetHits, redirectHits atomic.Int32
		targetSrv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		redirectSrv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
			redirectHits.Add(1)
			http.Redirect(w, r, targetSrv.URL+r.URL.Path, http.StatusFound)
		})
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled: true, Endpoint: strings.TrimPrefix(redirectSrv.URL, "https://"), CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatal(err)
		}
		emitSampleTelemetry(t, "redirect.span", "redirect_ops_total")
		if err := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second); err == nil {
			t.Fatal("expected redirect response to fail shutdown export")
		}
		if redirectHits.Load() == 0 || targetHits.Load() != 0 {
			t.Fatalf("redirectHits=%d targetHits=%d, want >0 and 0", redirectHits.Load(), targetHits.Load())
		}
	})
}

func TestCollectorOutageAndHangBoundsShutdown(t *testing.T) {
	t.Run("tcp_blackhole_never_blocks_requests_or_shutdown", func(t *testing.T) {
		logs := captureGlobals(t)
		_, caFile := newLoopbackCert(t)
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		accepted := make(chan net.Conn, 64)
		go func() {
			defer close(accepted)
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				select {
				case accepted <- c:
				default:
					_ = c.Close()
				}
			}
		}()
		t.Cleanup(func() {
			_ = ln.Close()
			for c := range accepted {
				_ = c.Close()
			}
		})
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled: true, Endpoint: ln.Addr().String(), CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })

		counter, err := otel.Meter("telemetry-test").Int64Counter("outage_requests_total")
		if err != nil {
			t.Fatal(err)
		}
		tracer := otel.Tracer("telemetry-test")
		startEmit := time.Now()
		for range 100 {
			ctx, span := tracer.Start(t.Context(), "ping")
			counter.Add(ctx, 1)
			span.End()
		}
		if elapsed := time.Since(startEmit); elapsed > 2*time.Second {
			t.Fatalf("instrumentation blocked on collector blackhole: %v", elapsed)
		}

		startStop := time.Now()
		shutdownErr := tel.Shutdown(context.WithoutCancel(t.Context()), 300*time.Millisecond)
		if elapsed := time.Since(startStop); elapsed > 1200*time.Millisecond || shutdownErr == nil {
			t.Fatalf("telemetry shutdown = %v in %v, want bounded failure", shutdownErr, elapsed)
		}
		logOut := logs.String()
		for _, secret := range []string{ln.Addr().String(), "127.0.0.1", "handshake", "EOF"} {
			if strings.Contains(logOut, secret) {
				t.Fatalf("collector outage leaked %q in logs: %s", secret, logOut)
			}
		}
	})

	t.Run("post_tls_hang_respects_export_timeout", func(t *testing.T) {
		logs := captureGlobals(t)
		cert, caFile := newLoopbackCert(t)
		entered := make(chan struct{}, 16)
		aborted := make(chan struct{}, 16)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		srv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				select {
				case aborted <- struct{}{}:
				default:
				}
			case <-release:
				w.WriteHeader(http.StatusOK)
			}
		})
		t.Cleanup(unblock)

		endpoint := strings.TrimPrefix(srv.URL, "https://")
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1, ExportIntervalMillis: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })

		emitSampleTelemetry(t, "hang.first", "hang_ops_total")
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("collector never received post-TLS export request")
		}
		select {
		case <-aborted:
		case <-time.After(2 * time.Second):
			t.Fatal("stalled post-TLS export did not time out within exportTimeout")
		}

		unblock()
		_ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second)
		logOut := logs.String()
		if !strings.Contains(logOut, "telemetry SDK reported an issue") {
			t.Fatalf("missing classified delivery failure log: %s", logOut)
		}
		if strings.Contains(logOut, endpoint) || strings.Contains(logOut, "127.0.0.1") {
			t.Fatalf("post-TLS stall leaked endpoint in logs: %s", logOut)
		}
	})
}

func TestOTLPBoundsCollectorResponseSize(t *testing.T) {
	makeReply := func(size int) []byte {
		b := protowire.AppendTag(nil, 99, protowire.BytesType)
		return protowire.AppendBytes(b, bytes.Repeat([]byte{'x'}, size))
	}
	withinLimit := makeReply(32 << 10)
	oversized := makeReply(65 << 10)

	for _, tc := range []struct {
		name       string
		bigPath    string
		payload    []byte
		wantReject bool
	}{
		{name: "within_limit", bigPath: "", payload: withinLimit, wantReject: false},
		{name: "traces_oversized", bigPath: "/v1/traces", payload: oversized, wantReject: true},
		{name: "metrics_oversized", bigPath: "/v1/metrics", payload: oversized, wantReject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureGlobals(t)

			cert, caFile := newLoopbackCert(t)
			var traceHits, metricHits atomic.Int32
			srv := newLoopbackTLSServer(t, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}, func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				switch r.URL.Path {
				case "/v1/traces":
					traceHits.Add(1)
				case "/v1/metrics":
					metricHits.Add(1)
				}
				w.Header().Set("Content-Type", "application/x-protobuf")
				w.WriteHeader(http.StatusOK)
				if tc.bigPath == "" || r.URL.Path == tc.bigPath {
					_, _ = w.Write(tc.payload)
				}
			})

			tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
				Enabled:              true,
				Endpoint:             strings.TrimPrefix(srv.URL, "https://"),
				CAFile:               caFile,
				SampleRatio:          1,
				ExportIntervalMillis: 5000,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })

			isResponseTooLarge := func(err error) bool {
				if err == nil {
					return false
				}
				_, maxBytes := errors.AsType[*http.MaxBytesError](err)
				return maxBytes || strings.Contains(err.Error(), "response body too large")
			}
			var sdkTooLarge atomic.Bool
			baseHandler := otel.GetErrorHandler()
			otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) {
				if isResponseTooLarge(err) {
					sdkTooLarge.Store(true)
				}
				baseHandler.Handle(err)
			}))

			emitSampleTelemetry(t, "oversized.span", "oversized_ops_total")

			shutdownErr := tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second)
			if traceHits.Load() == 0 || metricHits.Load() == 0 {
				t.Fatalf("%s: collector did not receive both trace (%d) and metric (%d) exports", tc.name, traceHits.Load(), metricHits.Load())
			}
			rejected := isResponseTooLarge(shutdownErr) || sdkTooLarge.Load()
			if rejected != tc.wantReject {
				t.Fatalf("%s: rejected=%v (shutdownErr=%v, sdkTooLarge=%v, logs=%q), want %v", tc.name, rejected, shutdownErr, sdkTooLarge.Load(), logs.String(), tc.wantReject)
			}
			if !tc.wantReject && shutdownErr != nil {
				t.Fatalf("%s: unexpected shutdown error: %v", tc.name, shutdownErr)
			}
			if tc.bigPath == "/v1/traces" && !strings.Contains(logs.String(), "telemetry SDK reported an issue") {
				t.Fatalf("%s: missing classified telemetry SDK log: %q", tc.name, logs.String())
			}
		})
	}
}

func TestStartFailureLeavesGlobalsUntouched(t *testing.T) {
	saveGlobals(t)
	srv, caFile, _ := newTLSCollector(t, http.StatusOK)
	endpoint := strings.TrimPrefix(srv.URL, "https://")

	sentinelTP := tracenoop.NewTracerProvider()
	sentinelMP := metricnoop.NewMeterProvider()
	sentinelProp := propagation.Baggage{}
	otel.SetTracerProvider(sentinelTP)
	otel.SetMeterProvider(sentinelMP)
	otel.SetTextMapPropagator(sentinelProp)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		cfg  telemetry.Config
	}{
		{
			name: "missing_ca_file",
			ctx:  t.Context(),
			cfg:  telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: filepath.Join(t.TempDir(), "missing.pem"), SampleRatio: 1},
		},
		{
			name: "canceled_exporter_init",
			ctx:  canceled,
			cfg:  telemetry.Config{Enabled: true, Endpoint: endpoint, CAFile: caFile, SampleRatio: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tel, err := telemetry.Start(tc.ctx, "invitations", tc.cfg)
			want := error(telemetry.ErrConfig)
			if tc.ctx.Err() != nil {
				want = tc.ctx.Err()
				if errors.Is(err, configerr.ErrInvalid) {
					t.Fatal("cancellation classified as invalid configuration")
				}
			}
			if !errors.Is(err, want) || tel != nil {
				t.Fatalf("Start() = (%v, %v), want (nil, %v)", tel, err, want)
			}
			if otel.GetTracerProvider() != sentinelTP {
				t.Fatalf("failed Start mutated global TracerProvider: %T", otel.GetTracerProvider())
			}
			if otel.GetMeterProvider() != sentinelMP {
				t.Fatalf("failed Start mutated global MeterProvider: %T", otel.GetMeterProvider())
			}
			if otel.GetTextMapPropagator() != sentinelProp {
				t.Fatalf("failed Start mutated global TextMapPropagator: %T", otel.GetTextMapPropagator())
			}
		})
	}

	t.Run("valid_start_installs_providers", func(t *testing.T) {
		tel, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
			Enabled:              true,
			Endpoint:             endpoint,
			CAFile:               caFile,
			SampleRatio:          1,
			ExportIntervalMillis: 60000,
		})
		if err != nil {
			t.Fatalf("Start(valid) = %v", err)
		}
		t.Cleanup(func() { _ = tel.Shutdown(context.WithoutCancel(t.Context()), 2*time.Second) })
		if otel.GetTracerProvider() == sentinelTP || otel.GetMeterProvider() == sentinelMP || otel.GetTextMapPropagator() == sentinelProp {
			t.Fatal("valid Start did not install global OTel providers")
		}
	})
}

func TestStartCancellationDuringExporterInitialization(t *testing.T) {
	srv, caFile, _ := newTLSCollector(t, http.StatusOK)
	cfg := telemetry.Config{Enabled: true, Endpoint: strings.TrimPrefix(srv.URL, "https://"), CAFile: caFile, SampleRatio: 1}
	for _, tc := range []struct{ name, instrument, field string }{
		{"trace_exporter_fault", "otel.sdk.exporter.span.inflight", "TraceExporter"},
		{"metric_exporter_fault", "otel.sdk.exporter.metric_data_point.inflight", "MetricExporter"},
		{"successful_setup", "otel.sdk.exporter.metric_data_point.inflight", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveGlobals(t)
			t.Setenv("OTEL_GO_X_OBSERVABILITY", "true")
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				view := func(i sdkmetric.Instrument) (sdkmetric.Stream, bool) {
					if i.Name == tc.instrument {
						cancel()
						if tc.field != "" {
							return sdkmetric.Stream{Name: i.Name, Aggregation: sdkmetric.AggregationLastValue{}}, true
						}
					}
					return sdkmetric.Stream{}, false
				}
				mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()), sdkmetric.WithView(view))
				t.Cleanup(func() { _ = mp.Shutdown(context.WithoutCancel(t.Context())) })
				otel.SetMeterProvider(mp)
				tp, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
				tel, err := telemetry.Start(ctx, "invitations", cfg)
				if tel != nil {
					_ = tel.Shutdown(context.WithoutCancel(t.Context()), time.Second)
					t.Fatal("startup published a handle after cancellation")
				}
				if !errors.Is(ctx.Err(), context.Canceled) {
					t.Fatal("exporter did not initialize the observed instrument")
				}
				if tc.field == "" {
					if !errors.Is(err, context.Canceled) || errors.Is(err, telemetry.ErrConfig) {
						t.Fatalf("expected cancellation for successful initialization, got %v", err)
					}
				} else if detail, ok := configerr.Details(err); errors.Is(err, context.Canceled) || !ok || detail.Field != tc.field {
					t.Fatalf("expected %s initialization failure despite cancellation, got %v", tc.field, err)
				}
				if otel.GetTracerProvider() != tp || otel.GetMeterProvider() != mp || otel.GetTextMapPropagator() != propagator {
					t.Fatal("interrupted startup published global providers")
				}
			})
		})
	}
}
