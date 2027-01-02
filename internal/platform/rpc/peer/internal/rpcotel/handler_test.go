package rpcotel_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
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
	}
	kinds := map[trace.SpanKind]int{}
	for _, span := range recorder.Ended() {
		kinds[span.SpanKind()]++
		if got := span.Status().Description; got != "Unavailable" {
			t.Errorf("%s span status = %q, want Unavailable", span.SpanKind(), got)
		}
	}
	if kinds[trace.SpanKindClient] != 1 || kinds[trace.SpanKindServer] != 1 {
		t.Fatalf("want one client and one server span, got %v", kinds)
	}
}
