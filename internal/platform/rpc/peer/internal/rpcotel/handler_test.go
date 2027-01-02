package rpcotel_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcotel"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRedactionPreservesRPCErrorAndSanitizesBothSpans(t *testing.T) {
	const private = "private-upstream-detail"
	recorder := oteltest.RecordSpans(t)
	reader := oteltest.RecordMetrics(t)
	var server *grpc.Server
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		server = g
		healthpb.RegisterHealthServer(g, &healthpb.UnimplementedHealthServer{})
	}, grpc.StatsHandler(rpcotel.Server(nil, nil)),
		grpc.UnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
			return nil, status.Error(codes.Unavailable, private)
		}))
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(rpcotel.Client("catalog", nil, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	start := time.Now()
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != private {
		t.Fatalf("telemetry changed the RPC error: %v", err)
	}
	server.GracefulStop()
	elapsed := time.Since(start).Seconds()
	metrics := oteltest.CollectMetrics(t, reader)
	for _, name := range []string{"rpc.client.call.duration", "rpc.server.call.duration"} {
		points := oteltest.HistogramPoints(t, metrics, name)
		if len(points) != 1 || points[0].Count != 1 || points[0].Sum <= 0 || points[0].Sum > elapsed {
			t.Fatalf("%s: expected one timed call within %gs, got %v", name, elapsed, points)
		}
		code, _ := points[0].Attributes.Value("rpc.status_code")
		if code.AsString() != "UNAVAILABLE" {
			t.Errorf("%s: unexpected status %v", name, code)
		}
		if name == "rpc.client.call.duration" {
			if peer, ok := points[0].Attributes.Value("rpc.peer"); !ok || peer.AsString() != "catalog" {
				t.Errorf("%s: rpc.peer = %v (ok=%t), want catalog", name, peer, ok)
			}
		}
	}
	kinds := map[trace.SpanKind]int{}
	for _, span := range recorder.Ended() {
		kinds[span.SpanKind()]++
		if got := span.Status().Description; got != "Unavailable" {
			t.Errorf("%s span status = %q, want Unavailable", span.SpanKind(), got)
		}
		if span.SpanKind() == trace.SpanKindClient {
			if !slices.Contains(span.Attributes(), attribute.String("rpc.peer", "catalog")) {
				t.Errorf("client span missing rpc.peer=catalog: %v", span.Attributes())
			}
		}
	}
	if kinds[trace.SpanKindClient] != 1 || kinds[trace.SpanKindServer] != 1 {
		t.Fatalf("want one client and one server span, got %v", kinds)
	}
}

func TestClientStripsPrivateTracingMetadata(t *testing.T) {
	const (
		firstTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
		secondTrace = "11111111111111111111111111111111"
		spanHex     = "0123456789abcdef"
		otherParent = "00-" + secondTrace + "-00f067aa0ba902b8-01"
	)
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(noop.NewTracerProvider())
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	received := make(chan metadata.MD, 1)
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, health.NewServer())
	}, grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		received <- md
		return handle(ctx, req)
	}))
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(rpcotel.Client("catalog", nil, nil)),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)

	tid, err := trace.TraceIDFromHex(firstTrace)
	if err != nil {
		t.Fatal(err)
	}
	sid, err := trace.SpanIDFromHex(spanHex)
	if err != nil {
		t.Fatal(err)
	}
	ts, err := trace.ParseTraceState("vendor=secret")
	if err != nil {
		t.Fatal(err)
	}
	bag, err := baggage.Parse("k=secret")
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
	})
	origMD := metadata.Pairs(
		"authorization", "Bearer keep-token",
		"x-custom", "keep-value",
		"traceparent", otherParent,
		"tracestate", "vendor=private",
	)
	src := metadata.NewOutgoingContext(t.Context(), origMD)
	src = metadata.AppendToOutgoingContext(src, "x-custom", "keep-appended", "Baggage", "k=private")
	src = baggage.ContextWithBaggage(src, bag)

	for _, tc := range []struct {
		name string
		ctx  context.Context
		want []string
	}{
		{"withSpan", trace.ContextWithSpanContext(src, sc), []string{"00-" + firstTrace + "-" + spanHex + "-01"}},
		{"withoutSpan", src, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := client.Check(tc.ctx, &healthpb.HealthCheckRequest{}); err != nil {
				t.Fatal(err)
			}
			md := <-received
			if got := md.Get("traceparent"); !slices.Equal(got, tc.want) {
				t.Errorf("server received traceparent %v, want %v", got, tc.want)
			}
			if len(md.Get("tracestate")) != 0 || len(md.Get("baggage")) != 0 {
				t.Error("server received private tracing metadata")
			}
			if !slices.Equal(md.Get("authorization"), []string{"Bearer keep-token"}) ||
				!slices.Equal(md.Get("x-custom"), []string{"keep-value", "keep-appended"}) {
				t.Error("client changed application metadata")
			}
			source, _ := metadata.FromOutgoingContext(tc.ctx)
			if !slices.Equal(source.Get("traceparent"), []string{otherParent}) ||
				!slices.Equal(source.Get("tracestate"), []string{"vendor=private"}) ||
				!slices.Equal(source.Get("baggage"), []string{"k=private"}) {
				t.Error("client changed caller's outgoing metadata")
			}
		})
	}
}
