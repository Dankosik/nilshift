package integration_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/tests/contract/rpc/gen/ratesv1"
	"example.com/backend/tests/fixtures/mtls"
)

const marker = "private-invitation-probe"

type scenario struct {
	name                 string
	clientDNS            string
	clientID             string
	checkHealth          bool
	requiresUser         bool
	check, claim, lookup codes.Code
	calls                int32
}

type rates struct {
	ratesv1.UnimplementedRatesServiceServer
	calls            atomic.Int32
	expectedPeer     atomic.Pointer[string]
	expectedClientID atomic.Pointer[string]
}

func unverifiedClaims() []metadata.MD {
	return []metadata.MD{
		metadata.Pairs("authorization", "Bearer "+marker),
		metadata.Pairs("x-delegator", "wrong.test", "x-user-id", marker),
		metadata.Pairs("cookie", marker, "idempotency-key", marker),
	}
}

func (s *rates) GetRate(ctx context.Context, req *ratesv1.GetRateRequest) (*ratesv1.GetRateResponse, error) {
	if wantPeer := s.expectedPeer.Load(); wantPeer != nil {
		wantClient := s.expectedClientID.Load()
		d, ok := delegation.Caller(ctx)
		if !ok || d.Peer != *wantPeer || wantClient == nil || d.Access.ClientID != *wantClient || d.Access.Subject != "admin" {
			return nil, status.Error(codes.Internal, "missing verified delegation")
		}
	}
	s.calls.Add(1)
	return &ratesv1.GetRateResponse{Tier: req.Tier, RateBps: new(int64(250))}, nil
}

func files(dir, name string) peer.TLS {
	return peer.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, name+".pem"),
		KeyFile:  filepath.Join(dir, name+".key"),
	}
}

func address(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func connect(t *testing.T, addr, dir, client string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", MaxBytes: 4096, TimeoutMillis: 4000}
	conn, err := rpcclient.ConnectTLS("rates", c, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, files(dir, client), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

type runningRates struct {
	addr   string
	svc    *rates
	cancel context.CancelFunc
	done   chan error
	once   sync.Once
}

func (r *runningRates) signal() { r.cancel() }

func (r *runningRates) wait(t *testing.T) {
	t.Helper()
	r.once.Do(func() {
		r.cancel()
		if err := <-r.done; err != nil {
			t.Error(err)
		}
	})
}

func startPeerServer(t *testing.T, addr string, server *peer.Server, svc *rates) *runningRates {
	t.Helper()
	done := make(chan error, 1)
	run, cancel := context.WithCancel(t.Context())
	go func() { done <- server.Serve(run) }()
	running := &runningRates{addr: addr, svc: svc, cancel: cancel, done: done}
	t.Cleanup(func() { running.wait(t) })
	return running
}

func startServiceRates(t *testing.T, dir string, access peer.ServiceAccess) *runningRates {
	t.Helper()
	addr := address(t)
	cfg := service.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	svc := &rates{}
	server, err := peer.NewServiceServer(cfg, files(dir, "server"), access, func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, svc)
	})
	if err != nil {
		t.Fatal(err)
	}
	return startPeerServer(t, addr, server, svc)
}

func startDelegatedRates(t *testing.T, dir string, trust *identity.Trust, peers map[string]delegation.PeerPolicy) *runningRates {
	t.Helper()
	addr := address(t)
	cfg := service.Server{ListenOn: addr, MaxConcurrent: 2, MaxBytes: 4096, TimeoutMillis: 1000, ShutdownWaitMillis: 4000}
	svc := &rates{}
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{
		Audience: "rates-rpc",
		Scopes:   map[string][]string{ratesv1.RatesService_GetRate_FullMethodName: {"rates.read"}},
		Peers:    peers,
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := guard.NewTLSServer(cfg, files(dir, "server"), func(g *grpc.Server) {
		ratesv1.RegisterRatesServiceServer(g, svc)
	})
	if err != nil {
		t.Fatal(err)
	}
	return startPeerServer(t, addr, server, svc)
}

func checkLogs(t *testing.T, tc scenario, logs []byte) {
	t.Helper()
	if bytes.Contains(logs, []byte(marker)) || bytes.Contains(logs, []byte(tc.clientDNS)) || bytes.Contains(logs, []byte("wrong.test")) {
		t.Fatal("RPC logs exposed private input or peer name")
	}
	var got []string
	for line := range bytes.Lines(logs) {
		var event struct {
			Msg    string `json:"msg"`
			Method string `json:"method"`
			Code   string `json:"handler_code"`
			Trace  string `json:"trace_id"`
			Span   string `json:"span_id"`
		}
		if json.Unmarshal(line, &event) == nil && event.Msg == "rpc" {
			if len(event.Trace) != 32 || len(event.Span) != 16 {
				t.Fatal("missing RPC trace correlation")
			}
			got = append(got, event.Method+" "+event.Code)
		}
	}
	healthClaim := codes.Unauthenticated.String()
	if !tc.checkHealth {
		healthClaim = codes.PermissionDenied.String()
	}
	want := []string{
		health.Health_Check_FullMethodName + " " + tc.check.String(),
		health.Health_Check_FullMethodName + " " + healthClaim,
		health.Health_List_FullMethodName + " " + codes.PermissionDenied.String(),
	}
	const lookup = ratesv1.RatesService_GetRate_FullMethodName + " "
	for range unverifiedClaims() {
		want = append(want, lookup+tc.claim.String())
	}
	want = append(want, lookup+tc.lookup.String())
	if tc.requiresUser {
		want = append(want,
			health.Health_Check_FullMethodName+" "+healthClaim,
			lookup+codes.OK.String(),
		)
	}
	if !slices.Equal(got, want) {
		t.Errorf("want completed RPC events %v, got %v", want, got)
	}
}

func newTestTrust(t *testing.T, provider *identitytest.Provider) *identity.Trust {
	t.Helper()
	trust, err := identity.NewTrust(identity.Config{
		Issuer: provider.Issuer, Roots: provider.Roots, Now: provider.Now,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 64 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(trust.Close)
	return trust
}

func TestRatesReadinessTracksRequiredKeys(t *testing.T) {
	t.Parallel()
	provider := identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
	provider.Down(true)
	trust := newTestTrust(t, provider)
	dir := t.TempDir()
	if err := mtls.Write(dir, "gateway.test"); err != nil {
		t.Fatal(err)
	}
	check := func(conn *grpc.ClientConn, want health.HealthCheckResponse_ServingStatus) {
		t.Helper()
		reply, err := health.NewHealthClient(conn).Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || reply.GetStatus() != want {
			t.Fatalf("health = (%v, %v), want %v", reply, err, want)
		}
	}

	const method = ratesv1.RatesService_GetRate_FullMethodName
	srv := startDelegatedRates(t, dir, trust, map[string]delegation.PeerPolicy{
		"gateway.test": {ClientID: "gateway-api", Methods: []string{method}, CheckHealth: true},
	})
	gatewayPeer, gatewayClient := "gateway.test", "gateway-api"
	srv.svc.expectedPeer.Store(&gatewayPeer)
	srv.svc.expectedClientID.Store(&gatewayClient)
	gateway := connect(t, srv.addr, dir, "gateway.test")
	check(gateway, health.HealthCheckResponse_NOT_SERVING)
	token := provider.SignAccess(t, map[string]any{"sub": "admin", "azp": "gateway-api"})
	ctx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
	lookup := ratesv1.NewRatesServiceClient(gateway)
	req := &ratesv1.GetRateRequest{Tier: new("priority")}
	if _, err := lookup.GetRate(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("lookup without verification keys = %v, want Unavailable", err)
	}
	provider.Down(false)
	provider.Advance(time.Minute)
	check(gateway, health.HealthCheckResponse_SERVING)
	if got, err := lookup.GetRate(ctx, req); err != nil || got.GetRateBps() != 250 {
		t.Fatalf("lookup with recovered keys = (%v, %v)", got, err)
	}
}

func TestServiceAccess(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(traces)
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		if err := traces.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	logs := oteltest.CaptureLogs(t)
	dir := t.TempDir()
	if err := mtls.Write(dir, "probe.test", "gateway.test", "gateway-nohealth.test", "worker.test"); err != nil {
		t.Fatal(err)
	}
	const method = ratesv1.RatesService_GetRate_FullMethodName
	serviceServer := startServiceRates(t, dir, peer.ServiceAccess{
		"probe.test":  nil,
		"worker.test": {method},
	})
	provider := identitytest.New(t, "gateway-api", "rates-rpc", "rates.read")
	trust := newTestTrust(t, provider)
	delegatedServer := startDelegatedRates(t, dir, trust, map[string]delegation.PeerPolicy{
		"gateway.test":          {ClientID: "gateway-api", Methods: []string{method}, CheckHealth: true},
		"gateway-nohealth.test": {ClientID: "gateway-nohealth-api", Methods: []string{method}, CheckHealth: false},
	})

	totalSpans := 0
	for _, tc := range []scenario{
		{
			name: "probe", clientDNS: "probe.test", checkHealth: true,
			check: codes.OK, claim: codes.PermissionDenied, lookup: codes.PermissionDenied,
		},
		{
			name: "gateway", clientDNS: "gateway.test", clientID: "gateway-api", checkHealth: true, requiresUser: true,
			check: codes.OK, claim: codes.Unauthenticated, lookup: codes.PermissionDenied, calls: 1,
		},
		{
			name: "gateway_without_health", clientDNS: "gateway-nohealth.test", clientID: "gateway-nohealth-api", requiresUser: true,
			check: codes.PermissionDenied, claim: codes.Unauthenticated, lookup: codes.PermissionDenied, calls: 1,
		},
		{
			name: "worker", clientDNS: "worker.test", checkHealth: true,
			check: codes.OK, claim: codes.Unauthenticated, lookup: codes.OK, calls: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := serviceServer
			if tc.requiresUser {
				srv = delegatedServer
				peerName, clientID := tc.clientDNS, tc.clientID
				srv.svc.expectedPeer.Store(&peerName)
				srv.svc.expectedClientID.Store(&clientID)
			}
			beforeCalls := srv.svc.calls.Load()
			logStart := len(logs.Bytes())
			conn := connect(t, srv.addr, dir, tc.clientDNS)
			healthClient := health.NewHealthClient(conn)
			reply, err := healthClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true))
			if tc.check == codes.PermissionDenied {
				if reply != nil || status.Code(err) != codes.PermissionDenied {
					t.Fatalf("gateway unexpectedly passed Check: %v %v", reply, err)
				}
			} else if err != nil || reply.GetStatus() != health.HealthCheckResponse_SERVING {
				t.Fatalf("want SERVING, got %v, %v", reply, err)
			}
			claim := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+marker))
			want := codes.Unauthenticated
			if !tc.checkHealth {
				want = codes.PermissionDenied
			}
			if got, err := healthClient.Check(claim, &health.HealthCheckRequest{}); got != nil || status.Code(err) != want {
				t.Fatalf("health check with application metadata returned %v, want %v", status.Code(err), want)
			}
			if list, err := healthClient.List(t.Context(), &health.HealthListRequest{}); list != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unexpected List response: %v %v", list, err)
			}
			req := &ratesv1.GetRateRequest{Tier: new("priority")}
			lookup := ratesv1.NewRatesServiceClient(conn)
			for _, md := range unverifiedClaims() {
				want := tc.claim
				ctx := metadata.NewOutgoingContext(t.Context(), md)
				var header, trailer metadata.MD
				got, err := lookup.GetRate(ctx, &ratesv1.GetRateRequest{Tier: new(marker)}, grpc.Header(&header), grpc.Trailer(&trailer))
				if got != nil || status.Code(err) != want || status.Convert(err).Message() != want.String() {
					t.Fatalf("expected public %s, got %s", want, status.Code(err))
				}
				public, err := json.Marshal([]metadata.MD{header, trailer})
				if err != nil || strings.Contains(string(public), marker) || strings.Contains(string(public), "_denied") {
					t.Fatal("unsafe response metadata")
				}
			}
			traced := metadata.NewOutgoingContext(t.Context(), metadata.Pairs(
				"traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
				"tracestate", "test=1"))
			rate, err := lookup.GetRate(traced, req)
			if tc.lookup == codes.OK {
				if err != nil || rate.GetTier() != "priority" || rate.GetRateBps() != 250 {
					t.Fatalf("want service lookup, got %v %v", rate, err)
				}
			} else if rate != nil || status.Code(err) != codes.PermissionDenied {
				t.Fatalf("unexpected business method response: %v %v", rate, err)
			}
			if tc.requiresUser {
				validDelegated := provider.SignAccess(t, map[string]any{
					"sub": "admin", "sid": "sess-1", "aud": "rates-rpc", "client_id": tc.clientID, "azp": tc.clientID,
				})
				delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+validDelegated))
				if got, err := healthClient.Check(delegCtx, &health.HealthCheckRequest{}); got != nil || status.Code(err) != want {
					t.Fatalf("unexpected delegated health response: %v, %v", got, err)
				}
				got, err := lookup.GetRate(delegCtx, req)
				if err != nil || got.GetTier() != "priority" || got.GetRateBps() != 250 {
					t.Fatalf("valid delegated lookup failed: %v, %v", got, err)
				}
			}
			_ = conn.Close()
			if n := srv.svc.calls.Load() - beforeCalls; n != tc.calls {
				t.Errorf("want %d business calls, got %d", tc.calls, n)
			}
			wantSpans := 4 + len(unverifiedClaims())
			if tc.requiresUser {
				wantSpans += 2
			}
			totalSpans += wantSpans
			checkLogs(t, tc, logs.Bytes()[logStart:])
		})
	}

	serviceServer.signal()
	delegatedServer.signal()
	serviceServer.wait(t)
	delegatedServer.wait(t)
	serverSpans := 0
	for _, span := range recorder.Ended() {
		if span.SpanKind() == trace.SpanKindServer {
			serverSpans++
		}
		text := fmt.Sprint(span.Name(), span.Attributes(), span.Status(), span.Events())
		if strings.Contains(text, marker) {
			t.Fatalf("unsafe RPC span: %s", text)
		}
	}
	if serverSpans != totalSpans {
		t.Errorf("want %d server spans, got %d", totalSpans, serverSpans)
	}
}
