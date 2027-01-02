package rpc_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/rpc"
	"example.com/backend/examples/rpc/gen/pricingv1"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

func TestQuoteOperation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		in        rpc.QuoteInput
		wantCents int64
		wantErr   error
	}{
		{"starter_min", rpc.QuoteInput{Plan: "starter", Seats: 1}, 1200, nil},
		{"team_five", rpc.QuoteInput{Plan: "team", Seats: 5}, 12500, nil},
		{"enterprise_max", rpc.QuoteInput{Plan: "enterprise", Seats: 500}, 2250000, nil},
		{"zero_seats", rpc.QuoteInput{Plan: "team", Seats: 0}, 0, rpc.ErrInvalidSeats},
		{"negative_seats", rpc.QuoteInput{Plan: "team", Seats: -3}, 0, rpc.ErrInvalidSeats},
		{"over_max_seats", rpc.QuoteInput{Plan: "team", Seats: 501}, 0, rpc.ErrInvalidSeats},
		{"unknown_plan", rpc.QuoteInput{Plan: "legacy", Seats: 2}, 0, rpc.ErrUnknownPlan},
		{"empty_plan", rpc.QuoteInput{Plan: "", Seats: 2}, 0, rpc.ErrUnknownPlan},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := rpc.Quote(t.Context(), tc.in)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Quote(%+v) error = %v, want %v", tc.in, err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if got != (rpc.QuoteResult{}) {
					t.Fatalf("Quote(%+v) returned non-zero result %+v on error", tc.in, got)
				}
				return
			}
			if got.Plan != tc.in.Plan || got.Seats != tc.in.Seats || got.MonthlyCents != tc.wantCents {
				t.Fatalf("Quote(%+v) = %+v, want %d cents", tc.in, got, tc.wantCents)
			}
		})
	}

	t.Run("canceled_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if got, err := rpc.Quote(ctx, rpc.QuoteInput{Plan: "team", Seats: 3}); !errors.Is(err, context.Canceled) || got != (rpc.QuoteResult{}) {
			t.Fatalf("Quote(canceled) = (%+v, %v), want zero and context.Canceled", got, err)
		}
	})

	t.Run("handler_requires_verified_peer_identity", func(t *testing.T) {
		t.Parallel()
		got, err := (rpc.Handler{}).Quote(t.Context(), &pricingv1.QuoteRequest{Plan: "team", Seats: 2})
		if got != nil || status.Code(err) != codes.PermissionDenied {
			t.Fatalf("Handler.Quote without peer identity = (%v, %v), want PermissionDenied", got, err)
		}
	})
}

func TestPeerPolicyRejectsUnknownStartupPeer(t *testing.T) {
	t.Parallel()
	dir := peertest.WriteStandardPKI(t, time.Now(), "checkout.test", "analytics.test")
	cfg := peerapi.Config{
		Server: service.Server{
			ListenOn:           "127.0.0.1:0",
			TimeoutMillis:      1000,
			ShutdownWaitMillis: 5000,
			MaxConcurrent:      8,
			MaxBytes:           4096,
		},
		TLS:          peertest.TLSFiles(dir, "server"),
		AllowedPeers: []string{"checkout.test", "analytics.test"},
	}
	if srv, err := peerapi.Service(cfg, rpc.Methods, rpc.Register); srv != nil || !errors.Is(err, configerr.ErrInvalid) {
		t.Fatalf("peerapi.Service with unknown peer = (%v, %v), want configerr.ErrInvalid", srv, err)
	}
}

func TestPricingMutualTLSTransport(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "checkout.test", "probe.test", "analytics.test")
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	cfg := peerapi.Config{
		Server: service.Server{
			ListenOn:           addr,
			TimeoutMillis:      1000,
			ShutdownWaitMillis: 5000,
			MaxConcurrent:      8,
			MaxBytes:           4096,
		},
		TLS:          peertest.TLSFiles(dir, "server"),
		AllowedPeers: []string{"checkout.test", "probe.test"},
	}
	draining := make(chan struct{})
	srv, err := peerapi.Service(cfg, rpc.Methods, rpc.Register, peer.WithDrainSignal(func(time.Time) {
		close(draining)
	}))
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}

	runCtx, stopServer := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.ServeOn(runCtx, lis) }()
	shutdown := sync.OnceFunc(func() {
		stopServer()
		if err := <-done; err != nil {
			t.Errorf("pricing server exit: %v", err)
		}
	})
	t.Cleanup(shutdown)

	connect := func(peerName string) *grpc.ClientConn {
		t.Helper()
		caller := rpcclient.Caller{ListenOn: "127.0.0.2:8080", MaxBytes: 4096, TimeoutMillis: 4000}
		conn, err := rpcclient.ConnectTLS("pricing", caller, rpcclient.Target{Target: addr, TimeoutMillis: 2000}, peertest.TLSFiles(dir, peerName), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}

	checkoutConn := connect("checkout.test")
	probeConn := connect("probe.test")
	analyticsConn := connect("analytics.test")

	probeHealth := healthpb.NewHealthClient(probeConn)
	reply, err := probeHealth.Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || reply.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("allowed probe health = (%v, %v), want SERVING", reply, err)
	}
	if !rpcclient.Ready(t.Context(), checkoutConn) {
		t.Fatal("expected checkout peer readiness check to report SERVING")
	}

	checkout := pricingv1.NewPricingServiceClient(checkoutConn)
	got, err := checkout.Quote(t.Context(), &pricingv1.QuoteRequest{Plan: "team", Seats: 5})
	if err != nil {
		t.Fatalf("allowed peer Quote failed: %v", err)
	}
	if got.GetPlan() != "team" || got.GetSeats() != 5 || got.GetMonthlyCents() != 12500 {
		t.Fatalf("Quote(team, 5) = %+v, want team/5/12500", got)
	}

	analytics := pricingv1.NewPricingServiceClient(analyticsConn)
	if denied, err := analytics.Quote(t.Context(), &pricingv1.QuoteRequest{Plan: "team", Seats: 5}); denied != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("unlisted peer Quote = (%v, %v), want Unavailable from TLS handshake refusal", denied, err)
	}
	if denied, err := healthpb.NewHealthClient(analyticsConn).Check(t.Context(), &healthpb.HealthCheckRequest{}); denied != nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("unlisted peer health = (%v, %v), want Unavailable from TLS handshake refusal", denied, err)
	}

	if denied, err := pricingv1.NewPricingServiceClient(probeConn).Quote(t.Context(), &pricingv1.QuoteRequest{Plan: "team", Seats: 5}); denied != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized method peer Quote = (%v, %v), want PermissionDenied", denied, err)
	}

	const planCanary = "canary-plan-value"
	for _, tc := range []struct {
		name string
		req  *pricingv1.QuoteRequest
	}{
		{"unknown_plan", &pricingv1.QuoteRequest{Plan: planCanary, Seats: 2}},
		{"zero_seats", &pricingv1.QuoteRequest{Plan: "team", Seats: 0}},
		{"excess_seats", &pricingv1.QuoteRequest{Plan: "enterprise", Seats: 501}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var header, trailer metadata.MD
			bad, err := checkout.Quote(t.Context(), tc.req, grpc.Header(&header), grpc.Trailer(&trailer))
			if bad != nil || status.Code(err) != codes.InvalidArgument {
				t.Fatalf("Quote(%+v) = (%v, %v), want InvalidArgument", tc.req, bad, err)
			}
			st := status.Convert(err)
			if strings.Contains(st.Message(), planCanary) || strings.Contains(st.Message(), "unknown plan") {
				t.Fatalf("InvalidArgument status leaked internal value: %q", st.Message())
			}
			for _, md := range []metadata.MD{header, trailer} {
				for _, values := range md {
					for _, value := range values {
						if strings.Contains(value, planCanary) {
							t.Fatalf("response metadata leaked input value: %q", value)
						}
					}
				}
			}
		})
	}

	stopServer()
	select {
	case <-draining:
	case <-time.After(3 * time.Second):
		t.Fatal("server did not enter shutdown drain")
	}

	var drainTrailer metadata.MD
	drainReply, err := probeHealth.Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.Trailer(&drainTrailer))
	if drainReply != nil || status.Code(err) != codes.Unavailable || !peer.Uncommitted(drainTrailer) {
		t.Fatalf("health during shutdown drain = (%v, %v, uncommitted=%t), want Unavailable+uncommitted", drainReply, err, peer.Uncommitted(drainTrailer))
	}
	if rpcclient.Ready(t.Context(), probeConn) {
		t.Fatal("health check still reported SERVING during shutdown drain")
	}

	shutdown()
	if rpcclient.Ready(t.Context(), probeConn) {
		t.Fatal("health check still reported SERVING after shutdown")
	}
}

func TestUnauthorizedPeerMethodDeniedOverMutualTLS(t *testing.T) {
	t.Parallel()
	dir := peertest.WriteStandardPKI(t, time.Now(), "checkout.test", "analytics.test")
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	srv, err := peer.NewServiceServer(
		service.Server{
			ListenOn:           addr,
			TimeoutMillis:      1000,
			ShutdownWaitMillis: 5000,
			MaxConcurrent:      8,
			MaxBytes:           4096,
		},
		peertest.TLSFiles(dir, "server"),
		peer.ServiceAccess{
			"checkout.test":  {pricingv1.PricingService_Quote_FullMethodName},
			"analytics.test": nil,
		},
		rpc.Register,
	)
	if err != nil {
		_ = lis.Close()
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- srv.ServeOn(runCtx, lis) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("service server exit: %v", err)
		}
	})

	caller := rpcclient.Caller{ListenOn: "127.0.0.2:8080", MaxBytes: 4096, TimeoutMillis: 4000}
	conn, err := rpcclient.ConnectTLS("pricing", caller, rpcclient.Target{Target: addr, TimeoutMillis: 2000}, peertest.TLSFiles(dir, "analytics.test"), "server.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	if reply, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil || reply.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("analytics health check = (%v, %v), want SERVING", reply, err)
	}
	if denied, err := pricingv1.NewPricingServiceClient(conn).Quote(t.Context(), &pricingv1.QuoteRequest{Plan: "team", Seats: 5}); denied != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("analytics Quote = (%v, %v), want PermissionDenied", denied, err)
	}
}
