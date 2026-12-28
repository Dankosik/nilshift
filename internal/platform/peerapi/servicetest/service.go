package servicetest

import (
	"context"
	"maps"
	"net"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"

	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peerapi"
	"example.com/backend/internal/platform/service"
)

func Start(t testing.TB, access peer.ServiceAccess, register func(*grpc.Server)) map[string]*grpc.ClientConn {
	t.Helper()
	names := slices.Sorted(maps.Keys(access))
	dir := peertest.WriteStandardPKI(t, time.Now(), names...)
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	cfg := peerapi.Config{
		Server: service.Server{ListenOn: addr, TimeoutMillis: 2000, MaxBytes: 1 << 20, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: names,
	}
	srv, err := peerapi.Service(cfg, func(name string) ([]string, bool) {
		methods, ok := access[name]
		return methods, ok
	}, register)
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	readyParent, failStartup := context.WithCancelCause(t.Context())
	defer failStartup(nil)
	done := make(chan error, 1)
	go func() {
		err := srv.ServeOn(t.Context(), lis)
		if err != nil {
			failStartup(err)
		}
		done <- err
	}()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	clients := make(map[string]*grpc.ClientConn, len(names))
	ctx, cancel := context.WithTimeout(readyParent, 5*time.Second)
	defer cancel()
	for _, name := range names {
		conn, err := rpcclient.ConnectWorkerTLS("service", cfg.Server.MaxBytes, service.Peer{Target: addr, TimeoutMillis: 3000}, peertest.TLSFiles(dir, name), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		resp, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("health check for %s: %v, %v (cause: %v)", name, resp, err, context.Cause(ctx))
		}
		clients[name] = conn
	}
	return clients
}
