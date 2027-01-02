package peer

import (
	"context"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type readinessHealthServer struct {
	healthpb.UnimplementedHealthServer
	ready    []func(context.Context) bool
	draining func() bool
}

func (h *readinessHealthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	if req.GetService() != "" {
		return nil, status.Error(codes.NotFound, "unknown service")
	}
	state := healthpb.HealthCheckResponse_SERVING
	for _, check := range h.ready {
		if ctx.Err() != nil || h.draining() || !check(ctx) {
			state = healthpb.HealthCheckResponse_NOT_SERVING
			break
		}
	}
	if cause := ctx.Err(); cause != nil {
		return nil, status.FromContextError(cause).Err()
	}
	if h.draining() {
		state = healthpb.HealthCheckResponse_NOT_SERVING
	}
	return &healthpb.HealthCheckResponse{Status: state}, nil
}
