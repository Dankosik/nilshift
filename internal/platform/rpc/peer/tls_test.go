package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	grpcpeer "google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func tlsPeerContext(ctx context.Context, names ...string) context.Context {
	return grpcpeer.NewContext(ctx, &grpcpeer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				Version:        tls.VersionTLS13,
				VerifiedChains: [][]*x509.Certificate{{{DNSNames: names}}},
			},
		},
	})
}

func TestNewTLSServerValidatesConfigAndTLS(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	c := service.Server{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	trust := peertest.TLSFiles(dir, "server")
	bad := c
	bad.MaxConcurrent = 0
	if server, err := NewTLSServer(bad, trust, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("invalid TLS server config accepted")
	}
	if server, err := NewServiceServer(bad, trust, ServiceAccess{"quotes.test": nil}, func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("invalid service server config accepted")
	}
	if server, err := NewTLSServer(c, trust, nil, func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("accepted nil peer list")
	}
	missingCA := trust
	missingCA.CAFile = filepath.Join(dir, "missing.pem")
	if server, err := NewTLSServer(c, missingCA, []string{"quotes.test"}, func(*grpc.Server) {}); err == nil || server != nil || strings.Contains(err.Error(), dir) {
		t.Fatalf("expected safe refusal for missing CA, got (%v, %v)", server, err)
	}
	server, err := NewTLSServer(c, trust, []string{"quotes.test"}, func(*grpc.Server) {}, WithRequiredUnaryMethods(""))
	if got, _ := configerr.Diagnostic(err); got != "configuration_invalid component=rpc field=AllowedMethods reason=invalid" || server != nil {
		t.Fatalf("expected malformed required method refused: server=%v err=%v", server, err)
	}
}

func TestMultiPeerTLSIdentifiesEachAllowedPeerAndRejectsUnlisted(t *testing.T) {
	discardLogs(t)
	if id, ok := Identity(t.Context()); ok || id != "" {
		t.Fatalf("empty context returned identity %q, %t", id, ok)
	}

	dir := peertest.WritePKI(t, time.Now(),
		peertest.CertSpec{Name: "server", SANs: []string{"server.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		peertest.CertSpec{Name: "portal.test", SANs: []string{"portal.test", "extra.unrelated.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "probe.test", SANs: []string{"probe.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		peertest.CertSpec{Name: "other.test", SANs: []string{"other.test"}, EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
	)
	lis := listenLocal(t)
	addr := lis.Addr().String()
	allowed := []string{"portal.test", "probe.test"}
	var mu sync.Mutex
	var seen []string
	server, err := NewTLSServer(service.Server{
		ListenOn: addr, TimeoutMillis: 1500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peertest.TLSFiles(dir, "server"), allowed, func(*grpc.Server) {}, WithUnaryInterceptors(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		id, ok := Identity(ctx)
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "missing identity")
		}
		mu.Lock()
		seen = append(seen, id)
		mu.Unlock()
		return handle(ctx, req)
	}))
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	allowed[0] = "other.test"

	startPeerServer(t, server, lis)

	dial := func(role string) *grpc.ClientConn {
		t.Helper()
		clientCfg := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		conn, err := rpcclient.ConnectTLS("multi", clientCfg, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, peertest.TLSFiles(dir, role), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}
	for _, role := range []string{"portal.test", "probe.test"} {
		resp, err := health.NewHealthClient(dial(role)).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("%s health check failed: %v, %v", role, resp, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	resp, err := health.NewHealthClient(dial("other.test")).Check(ctx, &health.HealthCheckRequest{})
	cancel()
	if resp != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("other.test unexpectedly succeeded: %v, %v", resp, err)
	}

	mu.Lock()
	got := slices.Clone(seen)
	mu.Unlock()
	if !slices.Equal(got, []string{"portal.test", "probe.test"}) {
		t.Fatalf("verified identities = %v, want [portal.test probe.test]", got)
	}
}

func TestServiceOnlyInterceptor(t *testing.T) {
	const (
		allowedMethod = "/example.v1.Service/Lookup"
		secondMethod  = "/example.v1.Service/Write"
	)
	for _, grants := range []ServiceAccess{
		nil,
		{},
		{"*.test": {allowedMethod}},
		{"worker.test": {health.Health_Check_FullMethodName}},
		{"worker.test": {health.Health_List_FullMethodName}},
		{"worker.test": {allowedMethod, allowedMethod}},
		{"worker.test": {allowedMethod, secondMethod, allowedMethod}},
	} {
		if interceptor, err := grants.UnaryServerInterceptor(); err == nil || interceptor != nil {
			t.Fatalf("accepted invalid grants %v", grants)
		}
	}
	interceptor, err := (ServiceAccess{"worker.test": {secondMethod, allowedMethod}}).UnaryServerInterceptor()
	if err != nil {
		t.Fatal(err)
	}
	info := &grpc.UnaryServerInfo{FullMethod: allowedMethod}
	called := false
	var gotID string
	next := func(ctx context.Context, _ any) (any, error) {
		called = true
		gotID, _ = Identity(ctx)
		return "ok", nil
	}
	authed := tlsPeerContext(t.Context(), "worker.test")
	cleanMD := metadata.NewIncomingContext(authed, metadata.Pairs(
		":authority", "server.test",
		"content-type", "application/grpc",
		"traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"tracestate", "congo=t61rcWkgMzE",
	))
	if reply, err := interceptor(cleanMD, nil, info, next); err != nil || reply != "ok" || !called || gotID != "worker.test" {
		t.Fatalf("valid ServiceOnly call failed: reply=%v err=%v called=%v id=%q", reply, err, called, gotID)
	}
	called = false
	if reply, err := interceptor(cleanMD, nil, &grpc.UnaryServerInfo{FullMethod: secondMethod}, next); err != nil || reply != "ok" || !called {
		t.Fatalf("second allowed method failed: reply=%v err=%v called=%v", reply, err, called)
	}
	called = false
	if reply, err := interceptor(authed, nil, &grpc.UnaryServerInfo{FullMethod: health.Health_Check_FullMethodName}, next); err != nil || reply != "ok" || !called {
		t.Fatalf("implicit health check failed: reply=%v err=%v called=%v", reply, err, called)
	}

	for _, tc := range []struct {
		name   string
		ctx    context.Context
		method string
		want   codes.Code
	}{
		{"missing_transport", t.Context(), allowedMethod, codes.PermissionDenied},
		{"unknown_peer_health", tlsPeerContext(t.Context(), "other.test"), health.Health_Check_FullMethodName, codes.PermissionDenied},
		{"unlisted_method", authed, "/example.v1.Service/Other", codes.PermissionDenied},
		{"authorization_header", metadata.NewIncomingContext(authed, metadata.Pairs("authorization", "Bearer token")), allowedMethod, codes.Unauthenticated},
		{"extra_metadata", metadata.NewIncomingContext(authed, metadata.Pairs("x-extra", "1")), allowedMethod, codes.Unauthenticated},
	} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			called = false
			if _, err := interceptor(tc.ctx, nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, next); status.Code(err) != tc.want || called {
				t.Fatalf("%s: err=%v called=%v, want %v", tc.name, err, called, tc.want)
			}
		})
	}
	if !AllowedMetadata(metadata.Pairs("authorization", "Bearer x"), true) {
		t.Fatal("AllowedMetadata rejected authorization when allowed")
	}
	if AllowedMetadata(metadata.Pairs("x-custom", "1"), true) {
		t.Fatal("AllowedMetadata accepted unknown header")
	}
}
