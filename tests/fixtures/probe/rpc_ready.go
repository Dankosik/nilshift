//go:build integration || keycloak

package probe

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

func WaitForRPC(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ready, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || ready.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("RPC startup readiness: %v, %v", ready, err)
	}
}
