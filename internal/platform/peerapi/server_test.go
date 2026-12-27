package peerapi_test

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestServiceRequiresExplicitHealth(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "reader.test")
	c := peerapi.Config{
		Server: service.Server{ListenOn: "127.0.0.1:8801", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"reader.test"},
	}
	mount := func(*grpc.Server) {}
	methods := []string{"/schedule.Route/Read"}
	if server, err := peerapi.Service(c, methods, mount); server != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("service with no health policy: %v", err)
	}
	server, err := peerapi.Service(c, append(methods, health.Health_Check_FullMethodName), mount)
	if err != nil {
		t.Fatal(err)
	}
	server.Stop()
}
