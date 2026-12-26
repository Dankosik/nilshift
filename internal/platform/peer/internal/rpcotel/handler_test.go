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

	"example.com/backend/internal/platform/peer/internal/rpcotel"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRedactionPreservesRPCErrorAndSanitizesBothSpans(t *testing.T) {
	const private = "private-upstream-detail"
	recorder := oteltest.RecordSpans(t)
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
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != private {
		t.Fatalf("telemetry changed the RPC error: %v", err)
	}
	server.GracefulStop()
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
