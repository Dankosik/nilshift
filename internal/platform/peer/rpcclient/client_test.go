package rpcclient

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/telemetry/otelviews"
)

func discardLogs(t testing.TB) {
	t.Helper()
	oteltest.SetLogOutput(t, io.Discard)
}

func TestClientReservesTimeForCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		call := callBudget("rates", 400*time.Millisecond, budget.CallerReserve)
		for _, tc := range []struct{ parent, want time.Duration }{
			{time.Second, 400 * time.Millisecond},
			{425 * time.Millisecond, 375 * time.Millisecond},
			{350 * time.Millisecond, 300 * time.Millisecond},
			{200 * time.Millisecond, 150 * time.Millisecond},
			{100 * time.Millisecond, 50 * time.Millisecond},
			{budget.CallerReserve + time.Nanosecond, time.Nanosecond},
			{50 * time.Millisecond, 0},
			{10 * time.Millisecond, 0},
		} {
			logs.Reset()
			parent, cancel := context.WithTimeout(t.Context(), tc.parent)
			var remaining time.Duration
			err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				deadline, ok := ctx.Deadline()
				if !ok || tc.want == 0 {
					t.Fatal("sent a request without a budget")
				}
				remaining = time.Until(deadline)
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			})
			if remaining != tc.want || status.Code(err) != codes.DeadlineExceeded || parent.Err() != nil {
				t.Errorf("parent %s: budget %s, error %v, parent error %v", tc.parent, remaining, err, parent.Err())
			}
			if StoppedBeforeDispatch(err) != (tc.want == 0) {
				t.Errorf("parent %s: StoppedBeforeDispatch = %t with %s available", tc.parent, StoppedBeforeDispatch(err), tc.want)
			}
			var event struct {
				Level     string `json:"level"`
				Msg       string `json:"msg"`
				Peer      string `json:"peer"`
				Outcome   string `json:"outcome"`
				RPCMethod string `json:"rpc_method"`
				Code      string `json:"grpc_code"`
			}
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("missing client log: %v (%s)", err, logs.String())
			}
			wantOutcome, wantLevel := "timeout", "INFO"
			if tc.want == 0 {
				wantOutcome, wantLevel = "budget_exhausted", "WARN"
			}
			if event.Level != wantLevel || event.Msg != "rpc client" || event.Peer != "rates" || event.RPCMethod != "/rates.v1.RatesService/GetRate" || event.Outcome != wantOutcome || event.Code != codes.DeadlineExceeded.String() {
				t.Errorf("parent %s: got log %+v, want level %s outcome %s", tc.parent, event, wantLevel, wantOutcome)
			}
			cancel()
		}
		logs.Reset()
		parent, cancel := context.WithTimeout(t.Context(), budget.CallerReserve)
		cancel()
		err := call(parent, "/rates.v1.RatesService/GetRate", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			t.Fatal("sent a canceled request")
			return nil
		})
		if status.Code(err) != codes.Canceled || !strings.Contains(logs.String(), `"outcome":"canceled"`) {
			t.Errorf("canceled at the reserve boundary: %v %s", err, logs.String())
		}
	})
}

func TestClientReservedStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		discardLogs(t)
		call := callBudget("catalog", time.Second, budget.CallerReserve)
		check := func(ctx context.Context, want time.Duration) {
			t.Helper()
			var got time.Duration
			err := call(ctx, "", nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				end, _ := ctx.Deadline()
				got = time.Until(end)
				return nil
			})
			if err != nil || got != want {
				t.Errorf("got %s, %v, want %s", got, err, want)
			}
		}

		parent, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(parent, 300*time.Millisecond)
		defer finish()
		check(stage, 700*time.Millisecond)
		nested, finishNested := WithReserve(stage, 100*time.Millisecond)
		defer finishNested()
		check(nested, 600*time.Millisecond)
		preview, stop := context.WithTimeout(stage, 120*time.Millisecond)
		defer stop()
		check(preview, 120*time.Millisecond)

		short, done := context.WithTimeout(parent, 100*time.Millisecond)
		defer done()
		optional, release := context.WithTimeout(short, 120*time.Millisecond)
		defer release()
		check(optional, 50*time.Millisecond)
		unreserved, closeStage := WithReserve(short, 0)
		defer closeStage()
		check(unreserved, 50*time.Millisecond)
		noDeadline, closeParent := WithReserve(t.Context(), 300*time.Millisecond)
		defer closeParent()
		later, closeLater := context.WithTimeout(noDeadline, 100*time.Millisecond)
		defer closeLater()
		check(later, 50*time.Millisecond)
	})
}

func TestClientExpiredStageBeforeDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		call := callBudget("invitations", time.Second, budget.CallerReserve)
		check := func(ctx context.Context, want codes.Code, outcome string) {
			t.Helper()
			logs.Reset()
			var trailer metadata.MD
			err := call(ctx, "/invitations.v1.InvitationsService/CreateInvitation", nil, nil, nil,
				func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					t.Fatal("sent a request after stage cancellation")
					return nil
				}, grpc.Trailer(&trailer))
			if !StoppedBeforeDispatch(err) || !StoppedBeforeDispatch(fmt.Errorf("create invitation: %w", err)) || len(trailer) != 0 {
				t.Fatalf("want local refusal without trailers, got %v and %v", err, trailer)
			}
			plain := status.Error(want, ctx.Err().Error())
			if !errors.Is(err, plain) || status.Convert(err).Message() != ctx.Err().Error() || StoppedBeforeDispatch(plain) {
				t.Fatalf("local refusal must preserve the status and remain distinct from it: %v", err)
			}
			var event struct {
				Level   string `json:"level"`
				Outcome string `json:"outcome"`
			}
			wantLevel := "INFO"
			if outcome == "budget_exhausted" {
				wantLevel = "WARN"
			}
			if status.Code(err) != want || json.Unmarshal(logs.Bytes(), &event) != nil || event.Outcome != outcome || event.Level != wantLevel {
				t.Fatalf("want %s/%s/%s, got %v and %s", want, wantLevel, outcome, err, logs.String())
			}
		}

		caller, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stage, finish := WithReserve(caller, budget.CallerReserve)
		defer finish()
		preview, stop := context.WithTimeout(stage, 10*time.Millisecond)
		defer stop()
		<-preview.Done()
		check(preview, codes.DeadlineExceeded, "timeout")
		<-stage.Done()
		check(stage, codes.DeadlineExceeded, "budget_exhausted")
		<-caller.Done()
		check(stage, codes.DeadlineExceeded, "timeout")

		short, closeCaller := context.WithTimeout(t.Context(), budget.CallerReserve)
		exhausted, closeStage := WithReserve(short, budget.CallerReserve)
		defer closeStage()
		check(exhausted, codes.DeadlineExceeded, "budget_exhausted")
		closeCaller()
		canceled, release := WithReserve(short, budget.CallerReserve)
		defer release()
		check(canceled, codes.Canceled, "canceled")
	})
}

func checkCallerReserve(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), budget.CallerReserve)
	defer cancel()
	_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.DeadlineExceeded || !StoppedBeforeDispatch(err) {
		t.Fatalf("RPC with only the caller reserve left = %v, want deadline exceeded before dispatch", err)
	}
}

func TestClientHealthLimitsAndCancellation(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observed := make(chan error, 1)
	probe := health.NewServer()
	addr := peertest.StartServer(t,
		func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, probe) },
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "exhausted" {
				return nil, status.Error(codes.ResourceExhausted, "peer quota reached")
			}
			if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "timeout" {
				if err := grpc.SetTrailer(ctx, metadata.Pairs("write-outcome", "uncommitted")); err != nil {
					return nil, err
				}
				return nil, status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())
			}
			if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "block" {
				cancel()
				<-ctx.Done()
				observed <- ctx.Err()
				return nil, ctx.Err()
			}
			return next(ctx, req)
		}),
	)

	caller := Caller{ListenOn: "127.0.0.1:8080", MaxBytes: 256, TimeoutMillis: 1500}
	conn, err := ConnectLocal("peer", caller, Target{Target: addr, TimeoutMillis: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if Ready(t.Context(), nil) {
		t.Fatal("missing connection reported ready")
	}
	if !Ready(t.Context(), conn) {
		t.Fatal("serving peer reported unavailable")
	}
	if got := logs.String(); got != "" {
		t.Errorf("serving readiness check emitted a log: %s", got)
	}
	probe.Shutdown()
	if Ready(t.Context(), conn) {
		t.Fatal("non-serving peer reported ready")
	}
	var readiness struct {
		Peer    string `json:"peer"`
		Code    string `json:"grpc_code"`
		Outcome string `json:"outcome"`
	}
	if err := json.Unmarshal(logs.Bytes(), &readiness); err != nil || readiness.Peer != "peer" || readiness.Code != "OK" || readiness.Outcome != "not_serving" {
		t.Errorf("non-serving readiness log = %s, want alias peer, gRPC OK, and not_serving", logs.String())
	}
	probe.Resume()
	checkCallerReserve(t, conn)

	client := healthpb.NewHealthClient(conn)
	req := &healthpb.HealthCheckRequest{Service: strings.Repeat("x", 253)}
	if proto.Size(req) != int(caller.MaxBytes) {
		t.Fatal("expected a request at the exact wire limit")
	}
	probe.SetServingStatus(req.GetService(), healthpb.HealthCheckResponse_SERVING)
	if _, err := client.Check(t.Context(), req); err != nil || StoppedBeforeDispatch(err) {
		t.Fatalf("at limit: %v", err)
	}
	req.Service += "x"
	logs.Reset()
	if _, err := client.Check(t.Context(), req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized request: %v", err)
	}
	if got := logs.String(); !strings.Contains(got, `"grpc_code":"ResourceExhausted"`) || !strings.Contains(got, `"outcome":"resource_exhausted"`) {
		t.Errorf("oversized request log = %s, want resource_exhausted", got)
	}
	if _, err := client.List(t.Context(), &healthpb.HealthListRequest{}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized response: %v", err)
	}
	logs.Reset()
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "exhausted"}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("exhausted peer quota: %v", err)
	}
	if got := logs.String(); !strings.Contains(got, `"outcome":"resource_exhausted"`) || strings.Contains(got, "peer quota reached") {
		t.Errorf("peer quota log = %s, want sanitized resource_exhausted", got)
	}
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "unknown"}); status.Code(err) != codes.NotFound || StoppedBeforeDispatch(err) || strings.Contains(err.Error(), "unknown service") {
		t.Fatalf("expected redacted status, got %v", err)
	}
	var trailer metadata.MD
	_, err = client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "timeout"}, grpc.Trailer(&trailer))
	if status.Code(err) != codes.DeadlineExceeded || StoppedBeforeDispatch(err) || !slices.Equal(trailer.Get("write-outcome"), []string{"uncommitted"}) {
		t.Fatalf("expected remote timeout with trailer, got %v and %v", err, trailer)
	}
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "block"}); status.Code(err) != codes.Canceled || StoppedBeforeDispatch(err) {
		t.Fatalf("canceled request: %v", err)
	}
	select {
	case err := <-observed:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("server observed %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation did not reach the server")
	}
}

func TestClientValidationRejectsAddressMismatchAndInvalidInputs(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	files := peertest.TLSFiles(dir, "quotes.test")
	validLocal := Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 4096}
	validTarget := Target{Target: "127.0.0.1:8081", TimeoutMillis: 400}

	for _, tc := range []struct {
		name   string
		peer   string
		caller Caller
		target Target
	}{
		{"bad_peer_name", "Bad Name", validLocal, validTarget},
		{"self_dial", "rates", validLocal, Target{Target: validLocal.ListenOn, TimeoutMillis: 400}},
		{"non_loopback_caller", "rates", Caller{ListenOn: "0.0.0.0:8080", TimeoutMillis: 1000, MaxBytes: 4096}, validTarget},
		{"non_loopback_target", "rates", validLocal, Target{Target: "rates.test:8081", TimeoutMillis: 400}},
		{"local_timeout_too_high", "rates", Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2001, MaxBytes: 4096}, validTarget},
		{"missing_reserve", "rates", validLocal, Target{Target: validTarget.Target, TimeoutMillis: 960}},
		{"short_peer_timeout", "rates", validLocal, Target{Target: validTarget.Target, TimeoutMillis: 24}},
		{"small_max_bytes", "rates", Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 255}, validTarget},
	} {
		t.Run("local/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectLocal(tc.peer, tc.caller, tc.target); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectLocal accepted invalid %s", tc.name)
			}
		})
	}

	validTLS := Caller{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096}
	for _, tc := range []struct {
		name       string
		caller     Caller
		target     Target
		serverName string
	}{
		{"unspecified_self_v4", validTLS, Target{Target: "127.0.0.1:8443", TimeoutMillis: 400}, "server.test"},
		{"unspecified_self_v6", validTLS, Target{Target: "[::1]:8443", TimeoutMillis: 400}, "server.test"},
		{"unspecified_self_localhost", validTLS, Target{Target: "localhost:8443", TimeoutMillis: 400}, "server.test"},
		{"loopback_self_localhost", Caller{ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, MaxBytes: 4096}, Target{Target: "localhost:8443", TimeoutMillis: 400}, "server.test"},
		{"wildcard_server", validTLS, Target{Target: "rates.test:8444", TimeoutMillis: 400}, "*.test"},
		{"missing_reserve", validTLS, Target{Target: "rates.test:8444", TimeoutMillis: 1000}, "server.test"},
	} {
		t.Run("tls/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectTLS("rates", tc.caller, tc.target, files, tc.serverName); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectTLS accepted invalid %s", tc.name)
			}
		})
	}

	t.Run("tls/minimum_caller_timeout", func(t *testing.T) {
		caller := validTLS
		target := Target{Target: "rates.test:8444", TimeoutMillis: 25}
		caller.TimeoutMillis = 100
		conn, err := ConnectTLS("rates", caller, target, files, "server.test")
		if err != nil {
			t.Fatalf("100ms caller rejected: %v", err)
		}
		_ = conn.Close()
		caller.TimeoutMillis = 99
		if conn, err := ConnectTLS("rates", caller, target, files, "server.test"); conn != nil || err == nil {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatal("accepted 99ms caller")
		}
	})

	t.Run("tls/timeout_overflow", func(t *testing.T) {
		caller := validTLS
		caller.TimeoutMillis = math.MaxInt64
		conn, err := ConnectTLS("rates", caller, Target{Target: "rates.test:8444", TimeoutMillis: 400}, files, "server.test")
		if conn != nil {
			_ = conn.Close()
			t.Fatal("accepted overflowing caller timeout")
		}
		if err == nil || !strings.Contains(err.Error(), "TimeoutMillis") || strings.Contains(err.Error(), "ShutdownWaitMillis") {
			t.Fatalf("want only caller timeout diagnostic, got %v", err)
		}
	})

	for _, tc := range []struct {
		name       string
		peerName   string
		maxBytes   int64
		target     Target
		serverName string
	}{
		{"badName", "Bad", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"smallBytes", "invitations", 128, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"largeBytes", "invitations", 2 << 20, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "server.test"},
		{"badTarget", "invitations", 4096, Target{Target: "not-an-endpoint", TimeoutMillis: 500}, "server.test"},
		{"zeroTimeout", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 0}, "server.test"},
		{"overflowTimeout", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: math.MaxInt64/int64(time.Millisecond) + 1}, "server.test"},
		{"wildcardServer", "invitations", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 500}, "*.test"},
	} {
		t.Run("worker/"+tc.name, func(t *testing.T) {
			if conn, err := ConnectWorkerTLS(tc.peerName, tc.maxBytes, tc.target, files, tc.serverName); err == nil || conn != nil {
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatalf("ConnectWorkerTLS accepted invalid %s", tc.name)
			}
		})
	}

	t.Run("nil_option", func(t *testing.T) {
		if conn, err := ConnectLocal("rates", validLocal, validTarget, nil); err == nil || conn != nil {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatal("ConnectLocal accepted nil option")
		}
		if conn, err := ConnectTLS("rates", validTLS, Target{Target: "rates.test:8444", TimeoutMillis: 400}, files, "server.test", nil); err == nil || conn != nil {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatal("ConnectTLS accepted nil option")
		}
		if conn, err := ConnectWorkerTLS("rates", 4096, Target{Target: "rates.test:8444", TimeoutMillis: 500}, files, "server.test", nil); err == nil || conn != nil {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatal("ConnectWorkerTLS accepted nil option")
		}
	})
}

func TestClientDialTargetsIPv4IPv6AndDNS(t *testing.T) {
	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	clientFiles := peertest.TLSFiles(dir, "quotes.test")
	serverFiles := peertest.TLSFiles(dir, "server")

	dnsConn, err := ConnectWorkerTLS("rates", 4096, Target{Target: "rates.internal:8443", TimeoutMillis: 30000}, clientFiles, "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer dnsConn.Close()
	if got := dnsConn.CanonicalTarget(); got != "dns:///rates.internal:8443" {
		t.Fatalf("DNS target = %q, want dns:///rates.internal:8443", got)
	}

	v6Listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Fatal(err)
	}
	serverCreds, err := serverFiles.ServerCredentials([]string{"quotes.test"})
	if err != nil {
		t.Fatal(err)
	}
	peertest.ServeOn(t, v6Listener, func(srv *grpc.Server) {
		healthpb.RegisterHealthServer(srv, health.NewServer())
	}, grpc.Creds(serverCreds))

	v6Target := v6Listener.Addr().String()
	v6Conn, err := ConnectTLS("rates",
		Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 2000, MaxBytes: 4096},
		Target{Target: v6Target, TimeoutMillis: 1000},
		clientFiles, "server.test",
	)
	if err != nil {
		t.Fatal(err)
	}
	defer v6Conn.Close()
	if !Ready(t.Context(), v6Conn) {
		t.Fatal("IPv6 mTLS health check failed")
	}
}

func TestClientIgnoresProxyWithNonLoopbackSubprocess(t *testing.T) {
	if os.Getenv("TEST_RPCCLIENT_NO_PROXY") == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestClientIgnoresProxyWithNonLoopbackSubprocess$")
		cmd.Env = append(os.Environ(), "TEST_RPCCLIENT_NO_PROXY=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("proxy subprocess: %v\n%s", err, out)
		}
		return
	}

	target, files := startDNSHealthServer(t, "rates.proxy.test", "", nil)
	var proxyHits atomic.Int32
	proxy := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != target {
			t.Errorf("unexpected proxy request: %s %s", r.Method, r.Host)
		}
		proxyHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	proxy.Start()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("https_proxy", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	conn, err := ConnectWorkerTLS("rates", 4096, Target{Target: target, TimeoutMillis: 1000}, files, "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !Ready(t.Context(), conn) || proxyHits.Load() != 0 {
		t.Fatalf("expected direct mTLS health check, proxy hits = %d", proxyHits.Load())
	}

	creds, err := files.ClientCredentials("server.test")
	if err != nil {
		t.Fatal(err)
	}
	control, err := grpc.NewClient("dns:///"+target, grpc.WithTransportCredentials(creds), grpc.WithAuthority("server.test"))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if Ready(ctx, control) || proxyHits.Load() == 0 {
		t.Fatal("control client did not reach the rejecting proxy")
	}
}

func startDNSHealthServer(t *testing.T, host, serviceConfig string, intercept grpc.UnaryServerInterceptor) (string, rpctls.TLS) {
	t.Helper()
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	oldResolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, socket.LocalAddr().String())
		},
	}
	dnsDone := make(chan struct{})
	go func() {
		defer close(dnsDone)
		var buf [1500]byte
		for {
			n, caller, readErr := socket.ReadFrom(buf[:])
			if readErr != nil {
				return
			}
			var msg dnsmessage.Message
			if err := msg.Unpack(buf[:n]); err != nil || len(msg.Questions) != 1 {
				continue
			}
			q := msg.Questions[0]
			msg.Response, msg.Authoritative, msg.Additionals = true, true, nil
			a := dnsmessage.Resource{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, TTL: 1}}
			switch {
			case q.Name.String() == host+"." && q.Type == dnsmessage.TypeA:
				a.Body = &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}
			case serviceConfig != "" && q.Name.String() == "_grpc_config."+host+"." && q.Type == dnsmessage.TypeTXT:
				a.Body = &dnsmessage.TXTResource{TXT: []string{serviceConfig}}
			default:
				msg.RCode = dnsmessage.RCodeNameError
			}
			if a.Body != nil {
				msg.Answers = []dnsmessage.Resource{a}
			}
			if reply, packErr := msg.Pack(); packErr == nil {
				_, _ = socket.WriteTo(reply, caller)
			}
		}
	}()
	t.Cleanup(func() {
		net.DefaultResolver = oldResolver
		_ = socket.Close()
		<-dnsDone
	})

	dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
	srvCreds, err := peertest.TLSFiles(dir, "server").ServerCredentials([]string{"quotes.test"})
	if err != nil {
		t.Fatal(err)
	}
	addr := peertest.StartServer(t,
		func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, health.NewServer()) },
		grpc.Creds(srvCreds),
		grpc.UnaryInterceptor(intercept),
	)

	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort(host, port), peertest.TLSFiles(dir, "quotes.test")
}

func TestClientDisablesDNSServiceConfigAndRetries(t *testing.T) {
	const retryTXT = `grpc_config=[{"serviceConfig":{"methodConfig":[{"name":[{}],"retryPolicy":{"maxAttempts":4,"initialBackoff":"0.01s","maxBackoff":"0.02s","backoffMultiplier":1.5,"retryableStatusCodes":["UNAVAILABLE"]}}]}}]`
	var attempts atomic.Int32
	target, clientFiles := startDNSHealthServer(t, "retry.test", retryTXT,
		func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
			attempts.Add(1)
			return nil, status.Error(codes.Unavailable, "forced unavailable")
		})
	clientCreds, err := clientFiles.ClientCredentials("server.test")
	if err != nil {
		t.Fatal(err)
	}

	control, err := grpc.NewClient("dns:///"+target,
		grpc.WithTransportCredentials(clientCreds),
		grpc.WithAuthority("server.test"),
		grpc.WithNoProxy(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	if _, err := healthpb.NewHealthClient(control).Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("control call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 4 {
		t.Fatalf("control without WithDisableServiceConfig/WithDisableRetry saw %d attempts, want 4", got)
	}

	attempts.Store(0)
	conn, err := ConnectWorkerTLS("rates", 4096, Target{Target: target, TimeoutMillis: 1000}, clientFiles, "server.test")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("rpcclient call = %v, want Unavailable", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("rpcclient saw %d attempts with DNS retryPolicy, want 1", got)
	}
}

func localHealthClient(t *testing.T, intercept grpc.UnaryServerInterceptor) healthpb.HealthClient {
	t.Helper()
	addr := peertest.StartServer(t,
		func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, health.NewServer()) },
		grpc.UnaryInterceptor(intercept),
	)

	conn, err := ConnectLocal("rates",
		Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
		Target{Target: addr, TimeoutMillis: 1000},
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return healthpb.NewHealthClient(conn)
}

func TestConcurrentReadDeadlines(t *testing.T) {
	started := make(chan struct{})
	expired := make(chan struct{})
	client := localHealthClient(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "optional" {
			<-ctx.Done()
			close(expired)
			return nil, ctx.Err()
		}
		close(started)
		select {
		case <-expired:
			return next(ctx, req)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	parent, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	stage, finish := WithReserve(parent, budget.CallerReserve)
	defer finish()
	result := make(chan error, 1)
	go func() {
		_, err := Read(stage, client.Check, &healthpb.HealthCheckRequest{})
		result <- err
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("required read finished before dispatch: %v", err)
	}
	short, stop := context.WithTimeout(stage, 120*time.Millisecond)
	defer stop()
	_, err := Read(short, client.Check, &healthpb.HealthCheckRequest{Service: "optional"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("optional read: %v, want deadline exceeded", err)
	}
	if err := <-result; err != nil {
		t.Fatalf("required read failed after optional timeout: %v", err)
	}
}

func TestCompletedCallSurvivesCancellationAtFinish(t *testing.T) {
	client := localHealthClient(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "occupied" {
			return nil, status.Error(codes.AlreadyExists, "private")
		}
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "canceled" {
			return nil, status.Error(codes.Canceled, "private")
		}
		return next(ctx, req)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: "occupied"}, grpc.OnFinish(func(error) { cancel() }))
	if ctx.Err() == nil || status.Code(err) != codes.AlreadyExists || strings.Contains(err.Error(), "private") {
		t.Errorf("completed rejection = %v, caller = %v", err, ctx.Err())
	}

	read, stop := context.WithCancel(t.Context())
	defer stop()
	reply, err := Read(read, func(ctx context.Context, req *healthpb.HealthCheckRequest, opts ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		return client.Check(ctx, req, append(opts, grpc.OnFinish(func(error) { stop() }))...)
	}, &healthpb.HealthCheckRequest{})
	if read.Err() == nil || err != nil || reply.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("completed read = %v, %v, caller = %v", reply, err, read.Err())
	}

	timed, expire := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer expire()
	_, err = Read(timed, func(ctx context.Context, req *healthpb.HealthCheckRequest, opts ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		return client.Check(ctx, req, append(opts, grpc.OnFinish(func(error) { <-ctx.Done() }))...)
	}, &healthpb.HealthCheckRequest{Service: "canceled"})
	if !errors.Is(timed.Err(), context.DeadlineExceeded) || status.Code(err) != codes.Canceled {
		t.Errorf("owner cancellation = %v, caller = %v", err, timed.Err())
	}
}

func TestClientRejectsOversizedServerHeaders(t *testing.T) {
	client := localHealthClient(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
		_ = grpc.SetHeader(ctx, metadata.Pairs("x-pad", strings.Repeat("a", 10<<10)))
		return handle(ctx, req)
	})
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{}); err == nil {
		t.Fatal("client accepted >8 KiB response headers")
	}
}

func TestClientReportsLocalDeadlineObservation(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	client := localHealthClient(t, func(_ context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "wait" {
			close(started)
			<-release
		}
		return nil, status.Error(codes.DeadlineExceeded, "private peer deadline reason")
	})
	check := func(ctx context.Context, service string, deadlineExpired bool) {
		t.Helper()
		logs.Reset()
		_, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: service})
		if status.Code(err) != codes.DeadlineExceeded || StoppedBeforeDispatch(err) {
			t.Fatalf("%s result = %v, want DeadlineExceeded after dispatch", service, err)
		}
		var event struct {
			Code                 string `json:"grpc_code"`
			Outcome              string `json:"outcome"`
			LocalDeadlineExpired bool   `json:"local_deadline_expired"`
		}
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil || event.Code != "DeadlineExceeded" || event.Outcome != "timeout" || event.LocalDeadlineExpired != deadlineExpired {
			t.Fatalf("%s log = %s, want timeout with local deadline expired %t", service, logs.String(), deadlineExpired)
		}
	}
	check(t.Context(), "peer", false)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	check(ctx, "wait", true)
	select {
	case <-started:
	default:
		t.Fatal("server did not start the RPC before the local deadline")
	}
}

func TestClientTraceparentMetadataIsolationAndSingleSpanEnd(t *testing.T) {
	const (
		firstTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
		secondTrace = "11111111111111111111111111111111"
		spanHex     = "0123456789abcdef"
	)

	t.Run("outgoingTraceHeaders", func(t *testing.T) {
		prev := otel.GetTracerProvider()
		otel.SetTracerProvider(noop.NewTracerProvider())
		t.Cleanup(func() { otel.SetTracerProvider(prev) })
		received := make(chan metadata.MD, 1)
		client := localHealthClient(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
			md, _ := metadata.FromIncomingContext(ctx)
			received <- md
			return handle(ctx, req)
		})
		tid, err := trace.TraceIDFromHex(firstTrace)
		if err != nil {
			t.Fatal(err)
		}
		sid, err := trace.SpanIDFromHex(spanHex)
		if err != nil {
			t.Fatal(err)
		}
		ts, err := trace.ParseTraceState("vendor=secret")
		if err != nil {
			t.Fatal(err)
		}
		bag, err := baggage.Parse("k=secret")
		if err != nil {
			t.Fatal(err)
		}
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    tid,
			SpanID:     sid,
			TraceFlags: trace.FlagsSampled,
			TraceState: ts,
		})
		const otherParent = "00-" + secondTrace + "-00f067aa0ba902b8-01"
		origMD := metadata.Pairs(
			"authorization", "Bearer keep-token",
			"x-custom", "keep-value",
			"traceparent", otherParent,
			"tracestate", "vendor=private",
		)
		src := metadata.NewOutgoingContext(t.Context(), origMD)
		src = metadata.AppendToOutgoingContext(src, "x-custom", "keep-appended", "Baggage", "k=private")
		src = baggage.ContextWithBaggage(src, bag)

		for _, tc := range []struct {
			name string
			ctx  context.Context
			want []string
		}{
			{"withSpan", trace.ContextWithSpanContext(src, sc), []string{"00-" + firstTrace + "-" + spanHex + "-01"}},
			{"withoutSpan", src, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := client.Check(tc.ctx, &healthpb.HealthCheckRequest{}); err != nil {
					t.Fatal(err)
				}
				md := <-received
				if got := md.Get("traceparent"); !slices.Equal(got, tc.want) {
					t.Errorf("server received traceparent %v, want %v", got, tc.want)
				}
				if len(md.Get("tracestate")) != 0 || len(md.Get("baggage")) != 0 {
					t.Error("server received private tracing metadata")
				}
				if !slices.Equal(md.Get("authorization"), []string{"Bearer keep-token"}) ||
					!slices.Equal(md.Get("x-custom"), []string{"keep-value", "keep-appended"}) {
					t.Error("client changed application metadata")
				}
				source, _ := metadata.FromOutgoingContext(tc.ctx)
				if !slices.Equal(source.Get("traceparent"), []string{otherParent}) ||
					!slices.Equal(source.Get("tracestate"), []string{"vendor=private"}) ||
					!slices.Equal(source.Get("baggage"), []string{"k=private"}) {
					t.Error("client changed caller's outgoing metadata")
				}
			})
		}
	})

	t.Run("singleSpanEndOnSuccessErrorAndPanic", func(t *testing.T) {
		recorder := oteltest.RecordSpans(t)
		reader := oteltest.RecordMetrics(t)
		discardLogs(t)

		var seenTP string
		var seenKeep []string
		addr := peertest.StartServer(t,
			func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, health.NewServer()) },
			grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
				if check, ok := req.(*healthpb.HealthCheckRequest); ok && check.GetService() == "fail" {
					return nil, status.Error(codes.Unavailable, "private downstream details")
				}
				md, _ := metadata.FromIncomingContext(ctx)
				if vals := md.Get("traceparent"); len(vals) == 1 {
					seenTP = vals[0]
				}
				seenKeep = md.Get("x-keep")
				return handle(ctx, req)
			}),
		)
		conn, err := ConnectLocal("catalog",
			Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			Target{Target: addr, TimeoutMillis: 1000},
		)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		client := healthpb.NewHealthClient(conn)

		outCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("x-keep", "1"))
		if _, err := client.Check(outCtx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatalf("ok call: %v", err)
		}
		if seenTP == "" || len(seenKeep) != 1 || seenKeep[0] != "1" {
			t.Fatalf("unexpected outgoing metadata on ok call: tp=%q keep=%v", seenTP, seenKeep)
		}

		if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: "fail"}); status.Code(err) != codes.Unavailable || strings.Contains(err.Error(), "private") {
			t.Fatalf("error call = %v, want sanitized Unavailable", err)
		}

		call := callBudget("catalog", 500*time.Millisecond, budget.CallerReserve)
		panicked := false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			_ = call(t.Context(), "/catalog.v1.CatalogService/GetOffer", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				panic("boom")
			})
		}()
		if !panicked {
			t.Fatal("expected panic to propagate")
		}

		spans := recorder.Ended()
		if len(spans) != 2 {
			t.Fatalf("ended spans = %d, want 2 (exactly one end per RPC)", len(spans))
		}
		if spans[0].Status().Code != otelcodes.Unset {
			t.Errorf("ok span status = %+v, want Unset", spans[0].Status())
		}
		if spans[1].Status().Code != otelcodes.Error || spans[1].Status().Description != codes.Unavailable.String() {
			t.Errorf("error span status = %+v, want Error/Unavailable", spans[1].Status())
		}
		for _, span := range spans {
			for _, kv := range span.Attributes() {
				k, v := string(kv.Key), kv.Value.String()
				if k == "server.address" || k == "server.port" || strings.HasPrefix(k, "network.peer.") ||
					strings.Contains(v, "127.0.0.1") || strings.Contains(v, "private") {
					t.Errorf("unsafe client span attribute %s=%s", k, v)
				}
			}
		}

		var totalCalls uint64
		var sawErrorType bool
		for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "rpc.client.call.duration") {
			totalCalls += dp.Count
			if v, ok := dp.Attributes.Value(attribute.Key("rpc.peer")); !ok || v.AsString() != "catalog" {
				t.Errorf("missing rpc.peer=catalog on %v", dp.Attributes)
			}
			if v, ok := dp.Attributes.Value(attribute.Key("error.type")); ok && v.AsString() == "UNAVAILABLE" {
				sawErrorType = true
			}
			for _, kv := range dp.Attributes.ToSlice() {
				k := string(kv.Key)
				if k == "server.address" || k == "server.port" || strings.HasPrefix(k, "network.peer.") {
					t.Errorf("high-cardinality attribute %s leaked into rpc.client.call.duration", k)
				}
			}
		}
		if totalCalls != 2 || !sawErrorType {
			t.Fatalf("rpc.client.call.duration count=%d sawErrorType=%t, want 2 and true", totalCalls, sawErrorType)
		}
	})

	t.Run("explicitProvidersAndMeterIsolation", func(t *testing.T) {
		discardLogs(t)
		addr := peertest.StartServer(t, func(srv *grpc.Server) { healthpb.RegisterHealthServer(srv, health.NewServer()) })

		sr := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(sr))
		t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

		mr := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(mr), sdkmetric.WithView(otelviews.Default()...))
		t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

		conn, err := ConnectLocal("explicit",
			Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
			Target{Target: addr, TimeoutMillis: 1000},
			WithMeterProvider(mp),
			WithTracerProvider(tp),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
		if len(sr.Ended()) != 1 {
			t.Fatalf("explicit tracer recorded %d spans, want 1", len(sr.Ended()))
		}
		var total uint64
		for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, mr), "rpc.client.call.duration") {
			total += dp.Count
		}
		if total != 1 {
			t.Fatalf("explicit meter recorded %d calls, want 1", total)
		}

		for _, name := range []string{"first_isolated_run", "second_isolated_run"} {
			t.Run(name, func(t *testing.T) {
				reader := oteltest.RecordMetrics(t)
				isoConn, err := ConnectLocal("iso",
					Caller{ListenOn: "127.0.0.1:8080", TimeoutMillis: 1500, MaxBytes: 4096},
					Target{Target: addr, TimeoutMillis: 1000},
				)
				if err != nil {
					t.Fatal(err)
				}
				defer isoConn.Close()
				if _, err := healthpb.NewHealthClient(isoConn).Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil {
					t.Fatal(err)
				}
				var count uint64
				for _, dp := range oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "rpc.client.call.duration") {
					count += dp.Count
				}
				if count != 1 {
					t.Fatalf("%s recorded %d calls, want 1", name, count)
				}
			})
		}
	})
}

func TestClientSuppressesHealthyCheckLogsAndSetsTLSAuthority(t *testing.T) {
	t.Run("health_check_log_suppression", func(t *testing.T) {
		logs := oteltest.CaptureLogs(t)
		call := callBudget("catalog", 500*time.Millisecond, budget.CallerReserve)

		if err := call(t.Context(), healthpb.Health_Check_FullMethodName, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return nil
		}); err != nil {
			t.Fatalf("healthy check = %v", err)
		}
		if logs.String() != "" {
			t.Fatalf("healthy Health/Check emitted log: %s", logs.String())
		}

		if err := call(t.Context(), healthpb.Health_Check_FullMethodName, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "down")
		}); status.Code(err) != codes.Unavailable {
			t.Fatalf("failed health check = %v, want Unavailable", err)
		}
		failedLog := logs.String()
		if !strings.Contains(failedLog, `"msg":"rpc client"`) ||
			!strings.Contains(failedLog, `"rpc_method":"/grpc.health.v1.Health/Check"`) ||
			!strings.Contains(failedLog, `"grpc_code":"Unavailable"`) {
			t.Fatalf("failed Health/Check missing expected log: %s", failedLog)
		}

		logs.Reset()
		if err := call(t.Context(), "/catalog.v1.CatalogService/GetOffer", nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			return nil
		}); err != nil {
			t.Fatalf("normal RPC = %v", err)
		}
		normalLog := logs.String()
		if !strings.Contains(normalLog, `"msg":"rpc client"`) ||
			!strings.Contains(normalLog, `"rpc_method":"/catalog.v1.CatalogService/GetOffer"`) ||
			!strings.Contains(normalLog, `"grpc_code":"OK"`) {
			t.Fatalf("healthy non-health RPC missing expected log: %s", normalLog)
		}
	})

	t.Run("tls_authority_matches_server_name", func(t *testing.T) {
		discardLogs(t)
		dir := peertest.WriteStandardPKI(t, time.Now(), "quotes.test")
		serverFiles := peertest.TLSFiles(dir, "server")
		clientFiles := peertest.TLSFiles(dir, "quotes.test")
		serverCreds, err := serverFiles.ServerCredentials([]string{"quotes.test"})
		if err != nil {
			t.Fatal(err)
		}

		authorities := make(chan []string, 2)
		addr := peertest.StartServer(t,
			func(srv *grpc.Server) {
				hs := health.NewServer()
				hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
				healthpb.RegisterHealthServer(srv, hs)
			},
			grpc.Creds(serverCreds),
			grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				md, _ := metadata.FromIncomingContext(ctx)
				authorities <- slices.Clone(md.Get(":authority"))
				return handler(ctx, req)
			}),
		)

		target := Target{Target: addr, TimeoutMillis: 1000}

		connTLS, err := ConnectTLS("rates", Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 2000, MaxBytes: 4096}, target, clientFiles, "server.test")
		if err != nil {
			t.Fatal(err)
		}
		defer connTLS.Close()
		if !Ready(t.Context(), connTLS) {
			t.Fatal("ConnectTLS health check failed")
		}
		if got := <-authorities; !slices.Equal(got, []string{"server.test"}) {
			t.Fatalf("ConnectTLS :authority = %v, want [server.test]", got)
		}
		checkCallerReserve(t, connTLS)

		connWorker, err := ConnectWorkerTLS("rates", 4096, target, clientFiles, "server.test")
		if err != nil {
			t.Fatal(err)
		}
		defer connWorker.Close()
		if !Ready(t.Context(), connWorker) {
			t.Fatal("ConnectWorkerTLS health check failed")
		}
		if got := <-authorities; !slices.Equal(got, []string{"server.test"}) {
			t.Fatalf("ConnectWorkerTLS :authority = %v, want [server.test]", got)
		}
	})
}

func TestReadClassifiesErrorsAndGuardsNilInvoke(t *testing.T) {
	req := &healthpb.HealthCheckRequest{Service: "inventory"}
	if reply, err := Read[healthpb.HealthCheckRequest, healthpb.HealthCheckResponse](t.Context(), nil, req); reply != nil || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("nil invoke = (%v, %v), want ErrAssembly", reply, err)
	}

	wantReply := &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}
	gotReply, err := Read(t.Context(), func(context.Context, *healthpb.HealthCheckRequest, ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		return wantReply, nil
	}, req)
	if err != nil || gotReply != wantReply {
		t.Fatalf("success Read = (%v, %v), want (%v, nil)", gotReply, err, wantReply)
	}

	setTrailer := func(opts []grpc.CallOption, md metadata.MD) {
		for _, opt := range opts {
			if trailer, ok := opt.(grpc.TrailerCallOption); ok {
				*trailer.TrailerAddr = md
			}
		}
	}

	if _, err := Read(t.Context(), func(_ context.Context, _ *healthpb.HealthCheckRequest, opts ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		setTrailer(opts, metadata.Pairs("write-outcome", "uncommitted"))
		return nil, status.Error(codes.ResourceExhausted, "busy")
	}, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("overloaded with uncommitted trailer = %v, want Unavailable", err)
	}

	if _, err := Read(t.Context(), func(context.Context, *healthpb.HealthCheckRequest, ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		return nil, status.Error(codes.ResourceExhausted, "too_large")
	}, req); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("ResourceExhausted without trailer = %v, want ResourceExhausted", err)
	}

	if _, err := Read(t.Context(), func(context.Context, *healthpb.HealthCheckRequest, ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		return nil, status.Error(codes.DeadlineExceeded, "timeout")
	}, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("DeadlineExceeded status = %v, want context.DeadlineExceeded", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if reply, err := Read(canceled, func(context.Context, *healthpb.HealthCheckRequest, ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		t.Error("invoked Read with a canceled context")
		return wantReply, nil
	}, req); reply != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Read = (%v, %v), want (nil, context.Canceled)", reply, err)
	}
}
