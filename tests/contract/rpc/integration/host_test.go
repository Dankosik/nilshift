package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
)

type workloadRates struct {
	ratesv1.UnimplementedRatesServiceServer
	calls atomic.Int32
}

func (s *workloadRates) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	s.calls.Add(1)
	if name, ok := peer.Identity(ctx); !ok || name != "worker.test" {
		return nil, status.Error(codes.PermissionDenied, "worker required")
	}
	return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(250))}, nil
}

func TestServiceAccessOnHost(t *testing.T) {
	dir := peertest.WritePKI(t, time.Now(),
		peertest.CertSpec{Name: "server", SANs: []string{"server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		peertest.CertSpec{Name: "worker", SANs: []string{"worker.test"}},
		peertest.CertSpec{Name: "probe", SANs: []string{"probe.test"}},
		peertest.CertSpec{Name: "other", SANs: []string{"other.test"}},
		peertest.CertSpec{Name: "both", SANs: []string{"worker.test", "probe.test"}},
	)
	serverTLS := files(dir, "server")
	pair, err := tls.LoadX509KeyPair(serverTLS.CertFile, serverTLS.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	roots, err := tlsroots.LoadFile(serverTLS.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	hostTLS := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
	}
	svc := new(workloadRates)
	register := func(g *grpc.Server) { ratesv1.RegisterRatesServiceServer(g, svc) }
	access := peer.ServiceAccess{"worker.test": {ratesv1.RatesService_GetRate_FullMethodName}, "probe.test": nil}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	cfg := service.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	managed, err := peer.NewServiceServer(cfg, serverTLS, access, register)
	if err != nil {
		_ = listener.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- managed.ServeOn(t.Context(), listener) }()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	authorize, err := access.UnaryServerInterceptor()
	if err != nil {
		t.Fatal(err)
	}
	access["worker.test"][0] = "/other.Service/Lookup"
	access["probe.test"] = []string{ratesv1.RatesService_GetRate_FullMethodName}
	startHost := func(cfg *tls.Config) string {
		return peertest.StartServer(t, func(g *grpc.Server) {
			register(g)
			healthpb.RegisterHealthServer(g, health.NewServer())
		}, grpc.Creds(credentials.NewTLS(cfg)), grpc.ChainUnaryInterceptor(authorize))
	}
	host := startHost(hostTLS)

	req := &ratesv1.GetRateRequest{Tier: new("priority")}
	for _, server := range []struct{ name, address string }{{"managed", addr}, {"host", host}} {
		t.Run(server.name, func(t *testing.T) {
			before := svc.calls.Load()
			worker := connect(t, server.address, dir, "worker")
			client := ratesv1.NewRatesServiceClient(worker)
			reply, err := client.GetRate(t.Context(), req, grpc.WaitForReady(true))
			if err != nil || reply.GetRateBps() != 250 {
				t.Fatalf("worker lookup = %v, %v", reply, err)
			}
			for _, md := range unverifiedClaims() {
				ctx := metadata.NewOutgoingContext(t.Context(), md)
				if got, err := client.GetRate(ctx, req); got != nil || status.Code(err) != codes.Unauthenticated {
					t.Fatalf("user metadata passed service policy: %v, %v", got, err)
				}
			}
			probe := connect(t, server.address, dir, "probe")
			if got, err := healthpb.NewHealthClient(probe).Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil || got.GetStatus() != healthpb.HealthCheckResponse_SERVING {
				t.Fatalf("probe health = %v, %v", got, err)
			}
			if got, err := ratesv1.NewRatesServiceClient(probe).GetRate(t.Context(), req); got != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("probe lookup = %v, %v", got, err)
			}
			if n := svc.calls.Load() - before; n != 1 {
				t.Fatalf("got %d handler calls, want only the authorized lookup", n)
			}
		})
	}

	unverified := hostTLS.Clone()
	unverified.ClientAuth = tls.RequireAnyClientCert
	for _, tc := range []struct{ name, address, client string }{
		{"no_verified_chain", startHost(unverified), "worker"},
		{"ambiguous_identity", host, "both"},
		{"unknown_identity", host, "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := svc.calls.Load()
			conn := connect(t, tc.address, dir, tc.client)
			if got, err := ratesv1.NewRatesServiceClient(conn).GetRate(t.Context(), req); got != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unverified lookup = %v, %v", got, err)
			}
			if got, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); got != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unverified health = %v, %v", got, err)
			}
			if svc.calls.Load() != before {
				t.Fatal("unverified peer reached the handler")
			}
		})
	}
}
