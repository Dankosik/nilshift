//go:build integration || keycloak

package probe

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

func WaitForRPC(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for state := conn.GetState(); state != connectivity.Ready; state = conn.GetState() {
		if state == connectivity.Idle {
			conn.Connect()
		}
		if state == connectivity.Shutdown || !conn.WaitForStateChange(ctx, state) {
			t.Fatalf("RPC startup connection: %v, %v", state, ctx.Err())
		}
	}
	ready, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || ready.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("RPC startup readiness: %v, %v", ready, err)
	}
}
