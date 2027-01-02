package unary_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	healthserver "google.golang.org/grpc/health"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/delegation/unary"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

func exchanger(t *testing.T, trust *identity.Trust) *delegation.Exchanger {
	t.Helper()
	ex, err := delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
		ClientID: "portal", ClientSecret: "private-secret", Timeout: time.Second, MaxBytes: 8192,
		Name: "owner", Audience: "owner-rpc",
	})
	if err != nil {
		t.Fatal(err)
	}
	return ex
}

func destination(dir, addr string) unary.Destination {
	return unary.Destination{
		ServerName: "server.test", TLS: peertest.TLSFiles(dir, "portal.test"),
		Caller: rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096},
		Peer:   rpcclient.Target{Target: addr, TimeoutMillis: 3000},
	}
}

func TestOpen(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	ex := exchanger(t, iss.Trust(t))
	d := destination(peertest.WriteStandardPKI(t, time.Now(), "portal.test"), "127.0.0.1:8081")
	noTLS, noBudget, negBudget := d, d, d
	noTLS.ServerName = ""
	noBudget.Peer.TimeoutMillis = 0
	negBudget.MinWriteBudget = -time.Millisecond
	for _, invalid := range []unary.Destination{noTLS, noBudget, negBudget} {
		if target, conn, err := unary.Open(ex, invalid, health.NewHealthClient); err == nil || conn != nil || target != nil {
			t.Fatal("invalid destination opened")
		}
	}
	t.Run("missing_exchanger", func(t *testing.T) {
		const want = "delegation requires a configured target"
		if target, conn, err := unary.Open(nil, d, health.NewHealthClient); err == nil || err.Error() != want || target != nil || conn != nil {
			t.Fatalf("Open with nil exchanger = %v, want %q and nil handles", err, want)
		}
	})
	t.Run("missing_constructor", func(t *testing.T) {
		const want = "delegation requires a client constructor"
		if target, conn, err := unary.Open[health.HealthClient](ex, noTLS, nil); err == nil || err.Error() != want || target != nil || conn != nil {
			t.Fatalf("Open with missing constructor = %v, want %q and nil handles", err, want)
		}
	})
	t.Run("write_budget_bounds", func(t *testing.T) {
		const want = "delegation requires time for the owner operation"
		for _, tc := range []struct {
			name    string
			timeout int64
			budget  time.Duration
			valid   bool
		}{
			{"negative_subms", 600, -time.Nanosecond, false},
			{"subms_positive_window", 600, 600*time.Millisecond - time.Nanosecond, true},
			{"equal_timeout", 600, 600 * time.Millisecond, false},
			{"subms_above_timeout", 600, 600*time.Millisecond + time.Nanosecond, false},
			{"timeout_overflow", math.MaxInt64/int64(time.Millisecond) + 1, 0, false},
			{"timeout_underflow", math.MinInt64/int64(time.Millisecond) - 1, 0, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cand := d
				cand.Peer.TimeoutMillis = tc.timeout
				cand.MinWriteBudget = tc.budget
				target, conn, err := unary.Open(ex, cand, health.NewHealthClient)
				if conn != nil {
					_ = conn.Close()
				}
				if tc.valid {
					if err != nil || target == nil || conn == nil {
						t.Fatalf("Open(%s) = (%v, %v, %v), want valid target", tc.name, target, conn, err)
					}
					return
				}
				if err == nil || err.Error() != want || target != nil || conn != nil {
					t.Fatalf("Open(%s) = (%v, %v, %v), want %q", tc.name, target, conn, err, want)
				}
			})
		}
		t.Run("max_duration_reaches_peer_validation", func(t *testing.T) {
			cand := d
			cand.Peer.TimeoutMillis = math.MaxInt64 / int64(time.Millisecond)
			cand.MinWriteBudget = 0
			target, conn, err := unary.Open(ex, cand, health.NewHealthClient)
			if conn != nil {
				_ = conn.Close()
			}
			detail, ok := configerr.Details(err)
			if target != nil || conn != nil || !ok || detail.Component != "peer" || detail.Field != "TimeoutMillis" || detail.Reason != "out_of_range" {
				t.Fatalf("Open(max duration) = (%v, %v, %v, detail=%+v), want peer TimeoutMillis out_of_range", target, conn, err, detail)
			}
		})
	})
	if _, _, err := unary.Open(ex, d, func(grpc.ClientConnInterface) health.HealthClient { return nil }); !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("missing client = %v, want ErrAssembly", err)
	}
	t.Run("constructor_panic", func(t *testing.T) {
		var opened *grpc.ClientConn
		resources, err := proc.Assemble(func(*proc.Scope) error {
			_, _, err := unary.Open(ex, d, func(cc grpc.ClientConnInterface) health.HealthClient {
				opened, _ = cc.(*grpc.ClientConn)
				panic("client setup failed")
			})
			return err
		})
		if !errors.Is(err, proc.ErrAssembly) || opened == nil {
			t.Fatalf("constructor failure: %v", err)
		}
		if err := resources.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := opened.GetState(); got != connectivity.Shutdown {
			_ = opened.Close()
			t.Fatalf("channel after failed assembly: %v", got)
		}
	})
	target, conn, err := unary.Open(ex, d, health.NewHealthClient)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !target.Valid() || new(unary.Target[health.HealthClient]).Valid() || iss.TokenRequests.Load() != 0 {
		t.Fatal("unexpected target or exchange during startup")
	}

	t.Run("attach", func(t *testing.T) {
		cfg := delegation.ExchangerConfig{
			ClientID: "portal", ClientSecret: "private-secret", Timeout: time.Second, MaxBytes: 8192,
			Name: "owner", Audience: "owner-rpc",
		}
		if _, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := unary.Attach(t.Context(), life, iss.Trust(t), cfg, noTLS, health.NewHealthClient)
			return err
		}); err == nil {
			t.Fatal("Attach accepted invalid destination")
		}
		emptyNameCfg := cfg
		emptyNameCfg.Name = ""
		if _, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := unary.Attach(t.Context(), life, iss.Trust(t), emptyNameCfg, d, health.NewHealthClient)
			return err
		}); err == nil {
			t.Fatal("Attach accepted empty target name")
		} else if detail, ok := configerr.Details(err); !ok || detail.Component != "rpc" || detail.Field != "PeerName" || detail.Reason != string(configerr.Invalid) {
			t.Fatalf("Attach with empty name = %v (detail=%+v), want rpc PeerName invalid", err, detail)
		}
		var failedConn *grpc.ClientConn
		failedRes, err := proc.Assemble(func(life *proc.Scope) error {
			_, err := unary.Attach(t.Context(), life, nil, cfg, d, func(cc grpc.ClientConnInterface) health.HealthClient {
				failedConn, _ = cc.(*grpc.ClientConn)
				return health.NewHealthClient(cc)
			})
			return err
		})
		if err == nil || failedConn == nil {
			t.Fatalf("Attach with nil trust = %v, conn=%v", err, failedConn)
		}
		if err := failedRes.Close(t.Context()); err != nil || failedConn.GetState() != connectivity.Shutdown {
			t.Fatalf("failed Attach close = %v, state=%v", err, failedConn.GetState())
		}
		var attachedConn *grpc.ClientConn
		var attached *unary.Target[health.HealthClient]
		resources, err := proc.Assemble(func(life *proc.Scope) error {
			var err error
			attached, err = unary.Attach(t.Context(), life, iss.Trust(t), cfg, d, func(cc grpc.ClientConnInterface) health.HealthClient {
				attachedConn, _ = cc.(*grpc.ClientConn)
				return health.NewHealthClient(cc)
			})
			return err
		})
		if err != nil || !attached.Valid() || attachedConn == nil {
			t.Fatalf("Attach = (%v, %v)", attached, err)
		}
		if err := resources.Close(t.Context()); err != nil || attachedConn.GetState() != connectivity.Shutdown {
			t.Fatalf("attached conn after close: %v, %v", attachedConn.GetState(), err)
		}
	})
}

type fixture struct {
	iss       *bearertest.Issuer
	ex        *delegation.Exchanger
	dest      unary.Destination
	ctx       context.Context
	subject   string
	delegated string
	received  atomic.Int32
	calls     atomic.Int32
}

func setup(t *testing.T, owner func(context.Context, string) error) *fixture {
	t.Helper()
	iss := bearertest.NewIssuer(t)
	iss.Clock.Store(1_700_000_000)
	trust := iss.Trust(t)
	f := &fixture{iss: iss, ex: exchanger(t, trust)}
	claims := iss.Claims("at+jwt")
	claims["sub"] = "private-user"
	f.subject = iss.Sign(t, claims)
	f.ctx = bearertest.AuthenticatedContext(t, trust, identity.Profile{ClientID: "web", Audience: "api"}, "read", f.subject)
	claims["azp"] = "portal"
	claims["aud"], claims["client_id"], claims["scope"], claims["exp"] = "owner-rpc", "portal", "create", iss.Clock.Load()+30
	f.delegated = iss.Sign(t, claims)
	iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		if r.PostFormValue("audience") != "owner-rpc" || r.PostFormValue("subject_token") != f.subject || r.PostFormValue("scope") != "create" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		tokenReply(w, f.delegated)
	})
	guard, err := delegation.NewServer(iss.Trust(t), delegation.ServerConfig{
		Scopes:   map[string][]string{health.Health_Check_FullMethodName: {"create"}},
		Audience: "owner-rpc", Peers: map[string]delegation.PeerPolicy{
			"portal.test": {ClientID: "portal", Methods: []string{health.Health_Check_FullMethodName}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	creds, err := peertest.TLSFiles(dir, "server").ServerCredentials(guard.AllowedPeers())
	if err != nil {
		t.Fatal(err)
	}
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		health.RegisterHealthServer(g, healthserver.NewServer())
	}, grpc.Creds(creds), grpc.ChainUnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			f.received.Add(1)
			return next(ctx, req)
		},
		guard.UnaryServerInterceptor(),
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			f.calls.Add(1)
			check, ok := req.(*health.HealthCheckRequest)
			if !ok {
				return nil, status.Error(codes.Unimplemented, "unexpected method")
			}
			if err := owner(ctx, check.GetService()); err != nil {
				return nil, err
			}
			return &health.HealthCheckResponse{Status: health.HealthCheckResponse_SERVING}, nil
		},
	))
	f.dest = destination(dir, addr)
	return f
}

func tokenReply(w http.ResponseWriter, raw string) {
	_ = json.MarshalWrite(w, map[string]string{
		"access_token": raw, "token_type": "Bearer", "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
	})
}

type observedClient struct {
	health.HealthClient
	before func(context.Context)
}

func (c observedClient) Check(ctx context.Context, req *health.HealthCheckRequest, opts ...grpc.CallOption) (*health.HealthCheckResponse, error) {
	c.before(ctx)
	return c.HealthClient.Check(ctx, req, opts...)
}

func (f *fixture) open(t *testing.T, before func(context.Context)) *unary.Target[health.HealthClient] {
	t.Helper()
	target, conn, err := unary.Open(f.ex, f.dest, func(cc grpc.ClientConnInterface) health.HealthClient {
		client := health.NewHealthClient(cc)
		if before == nil {
			return client
		}
		return observedClient{client, before}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return target
}

func checkProblem(t *testing.T, r *http.Request, err error, want int, code string) {
	t.Helper()
	w := httptest.NewRecorder()
	unary.Policy("create").Problem(r.Context(), w, err)
	assertProblem(t, w, want, code)
}

func assertProblem(t *testing.T, w *httptest.ResponseRecorder, want int, code string) {
	t.Helper()
	var p struct {
		Code string `json:"code"`
	}
	if w.Code != want || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != code {
		t.Fatalf("got %d %s, want %d %s", w.Code, w.Body, want, code)
	}
	challenge := ""
	if want == 401 {
		challenge = "Bearer"
	}
	if w.Header().Get("WWW-Authenticate") != challenge {
		t.Fatalf("expected challenge %q", challenge)
	}
}

func serving(reply *health.HealthCheckResponse) bool {
	return reply.GetStatus() == health.HealthCheckResponse_SERVING
}

func TestWriteRequestLimit(t *testing.T) {
	f := setup(t, func(context.Context, string) error { return nil })
	f.dest.Caller.MaxBytes = 256
	target := f.open(t, nil)
	write := func(n int) (*health.HealthCheckResponse, error) {
		return unary.Write(f.ctx, target, []string{"create"}, health.HealthClient.Check,
			&health.HealthCheckRequest{Service: strings.Repeat("x", n)}, serving)
	}
	reply, err := write(254)
	failure, ok := errors.AsType[*unary.CallError](err)
	if !ok || failure.Stage != unary.StageBeforeInvoke || status.Code(err) != codes.ResourceExhausted || reply != nil || f.received.Load() != 0 {
		t.Fatalf("oversized request: %v, received=%d", err, f.received.Load())
	}
	checkProblem(t, httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/", nil), err, 413, "too_large")
	readReply, readErr := unary.Read(f.ctx, target, []string{"create"}, health.HealthClient.Check,
		&health.HealthCheckRequest{Service: strings.Repeat("x", 254)}, serving)
	readFailure, ok := errors.AsType[*unary.CallError](readErr)
	if !ok || readFailure.Stage != unary.StageRPC || status.Code(readErr) != codes.ResourceExhausted || readReply != nil {
		t.Fatalf("oversized read: %v", readErr)
	}
	checkProblem(t, httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/", nil), readErr, 502, "invalid_reply")
	if reply, err := write(253); err != nil || !serving(reply) || f.calls.Load() != 1 {
		t.Fatalf("exact limit: %v, calls=%d", err, f.calls.Load())
	}
}

func TestReplyValidation(t *testing.T) {
	f := setup(t, func(context.Context, string) error { return nil })
	target := f.open(t, nil)
	req := &health.HealthCheckRequest{}
	check := health.HealthClient.Check
	if _, err := unary.Write(f.ctx, target, []string{"create"}, check, req, nil); !errors.Is(err, identity.ErrConfig) || f.iss.TokenRequests.Load() != 0 {
		t.Fatalf("missing validator reached exchange or returned %v", err)
	}
	reject := func(*health.HealthCheckResponse) bool { return false }
	r := httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/", nil)
	read, err := unary.Read(f.ctx, target, []string{"create"}, check, req, reject)
	if read != nil || err == nil {
		t.Fatal("returned invalid read result")
	}
	checkProblem(t, r, err, 502, "invalid_reply")
	written, err := unary.Write(f.ctx, target, []string{"create"}, check, req, reject)
	if written != nil || err == nil || f.calls.Load() != 2 {
		t.Fatal("expected invalid confirmation after dispatch")
	}
	checkProblem(t, r, err, 500, "outcome_unknown")
	nilReply := func(health.HealthClient, context.Context, *health.HealthCheckRequest, ...grpc.CallOption) (*health.HealthCheckResponse, error) {
		return nil, nil
	}
	written, err = unary.Write(f.ctx, target, []string{"create"}, nilReply, req, func(*health.HealthCheckResponse) bool {
		t.Fatal("validator invoked on nil reply")
		return true
	})
	if written != nil || err == nil {
		t.Fatal("accepted nil reply")
	}
	checkProblem(t, r, err, 500, "outcome_unknown")
}

func TestPortalRejectsNonDelegablePolicies(t *testing.T) {
	if unary.Policy() != nil || (unary.Rejections{}).Policy() != nil {
		t.Fatal("empty scope list returned a policy")
	}
	var nilCallErr *unary.CallError
	if nilCallErr.Error() != "<nil>" || nilCallErr.Unwrap() != nil {
		t.Fatalf("nil CallError = (%q, %v), want (<nil>, nil)", nilCallErr.Error(), nilCallErr.Unwrap())
	}
	w := httptest.NewRecorder()
	unary.Policy("create").Problem(t.Context(), w, nilCallErr)
	assertProblem(t, w, 500, "internal")
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	canceledW := httptest.NewRecorder()
	unary.Policy("create").Problem(canceledCtx, canceledW, errors.Join(nilCallErr, context.Canceled))
	if canceledW.Body.Len() != 0 {
		t.Fatalf("canceled typed-nil CallError wrote response: %s", canceledW.Body.String())
	}
	for _, scopes := range [][]string{nil, {"read", "openid"}, {"read", "offline_access"}} {
		_, err := bearer.Protect(web.Routes{
			Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
				register("GET /items", "items", scopes, func(http.ResponseWriter, *http.Request) {})
			},
			Policies: map[string]web.RoutePolicy{"items": unary.Policy(scopes...).Route()},
		})
		if err == nil {
			t.Errorf("registered non-delegable scopes %v", scopes)
		}
	}
}

func TestPortalCommand(t *testing.T) {
	f := setup(t, func(_ context.Context, name string) error {
		if name == "conflict" {
			return status.Error(codes.AlreadyExists, "conflict")
		}
		return nil
	})
	target := f.open(t, nil)
	policy := unary.Rejections{
		AlreadyExists: func(w http.ResponseWriter) { web.Problem(w, http.StatusConflict) },
	}.Policy("create")
	type input struct{ Name string }
	create := func(ctx context.Context, scopes []string, _ string, body input) (*health.HealthCheckResponse, error) {
		defer clear(scopes)
		if body.Name == "" {
			return nil, web.StatusError(http.StatusBadRequest)
		}
		return unary.Write(ctx, target, scopes, health.HealthClient.Check, &health.HealthCheckRequest{Service: body.Name}, serving)
	}
	mux, err := web.Protect(nil, web.Routes{
		Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			register("POST /items", "create", []string{"create"}, func(w http.ResponseWriter, r *http.Request) {
				httpcommand.RunJSON(w, r, policy, 128, create,
					func(w http.ResponseWriter, _ *health.HealthCheckResponse) { w.WriteHeader(http.StatusCreated) })
			})
		},
		Policies: map[string]web.RoutePolicy{"create": policy.Route()},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		want int
		code string
	}{
		{`{}`, 400, "invalid_request"},
		{`{"Name":"conflict"}`, 409, "conflict"},
		{`{"Name":"ok"}`, 201, ""},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/items", strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"30000000-0000-4000-8000-0000000000ab"`)
		mux.ServeHTTP(w, r)
		if tc.code != "" {
			assertProblem(t, w, tc.want, tc.code)
		} else if w.Code != tc.want {
			t.Fatalf("create returned %d", w.Code)
		}
	}
}

func TestWriteDelivery(t *testing.T) {
	f := setup(t, func(ctx context.Context, name string) error {
		if name == "confirmed" {
			peer.MarkUncommitted(ctx)
		}
		return status.Error(codes.DeadlineExceeded, "private-cause")
	})
	for _, tc := range []struct {
		name      string
		stage     unary.Stage
		kind      unary.Operation
		confirmed bool
		want      int
		code      string
	}{
		{"local", unary.StageBeforeInvoke, unary.OperationWrite, false, 504, "timeout"},
		{"possible", unary.StageRPC, unary.OperationWrite, false, 500, "outcome_unknown"},
		{"confirmed", unary.StageRPC, unary.OperationWrite, true, 504, "timeout"},
		{"read", unary.StageRPC, unary.OperationRead, false, 504, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			timeout := 600 * time.Millisecond
			if tc.name == "local" {
				timeout = 100 * time.Millisecond
			}
			parent, cancel := context.WithTimeout(f.ctx, timeout)
			defer cancel()
			r := httptest.NewRequestWithContext(parent, http.MethodPost, "/", nil)
			var entered int
			target := f.open(t, func(ctx context.Context) {
				entered++
				if tc.name == "local" {
					<-ctx.Done()
				}
			})
			call := unary.Write[health.HealthClient, health.HealthCheckRequest, health.HealthCheckResponse]
			if tc.name == "read" {
				call = unary.Read[health.HealthClient, health.HealthCheckRequest, health.HealthCheckResponse]
			}
			before := f.calls.Load()
			reply, err := call(parent, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: tc.name}, serving)
			failure, ok := errors.AsType[*unary.CallError](err)
			if reply != nil || !ok || status.Code(err) != codes.DeadlineExceeded || failure.Stage != tc.stage || failure.Kind != tc.kind || failure.OwnerConfirmedUncommitted != tc.confirmed {
				t.Fatalf("unexpected result %+v, %+v", reply, err)
			}
			calls := int32(1)
			if tc.name == "local" {
				calls = 0
			}
			if entered != 1 || parent.Err() != nil || f.calls.Load()-before != calls {
				t.Fatalf("client entries=%d parent=%v handler entries=%d", entered, parent.Err(), f.calls.Load()-before)
			}
			checkProblem(t, r, err, tc.want, tc.code)
		})
	}
}

type logWriter func(string)

func (fn logWriter) Write(p []byte) (int, error) { fn(string(p)); return len(p), nil }

func capture(t *testing.T, fn logWriter) {
	t.Helper()
	oteltest.SetLogOutput(t, fn)
}

func assertFailureEvent(t *testing.T, logLine string, spans []sdktrace.ReadOnlySpan, want map[string]string) {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(logLine), &fields); err != nil {
		t.Fatalf("decode failure log %q: %v", logLine, err)
	}
	if fields["msg"] != "delegated RPC failure" {
		t.Errorf("log msg = %v, want delegated RPC failure", fields["msg"])
	}
	for _, key := range []string{"stage", "kind", "evidence", "target", "grpc_code", "reason", "budget_check"} {
		got, exists := fields[key]
		expectedVal, expected := want[key]
		if exists != expected || expected && got != expectedVal {
			t.Errorf("log %s = %v, want %q (present %t)", key, got, expectedVal, expected)
		}
	}
	attrs := make([]attribute.KeyValue, 0, len(want))
	for key, value := range want {
		attrs = append(attrs, attribute.String(key, value))
	}
	wantSet := attribute.NewSet(attrs...)
	var events int
	for _, s := range spans {
		for _, event := range s.Events() {
			if event.Name != "delegated RPC failure" {
				continue
			}
			events++
			got := attribute.NewSet(slices.Clone(event.Attributes)...)
			if !got.Equals(&wantSet) {
				t.Errorf("unexpected attributes %v, want %v", event.Attributes, attrs)
			}
		}
	}
	if events != 1 {
		t.Errorf("recorded %d failure events, want 1", events)
	}
}

func TestDiagnosticsAndMetadata(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	spans := oteltest.RecordSpans(t)
	got := make(chan metadata.MD, 1)
	f := setup(t, func(ctx context.Context, name string) error {
		md, _ := metadata.FromIncomingContext(ctx)
		got <- md
		peer.MarkUncommitted(ctx)
		_ = grpc.SetTrailer(ctx, metadata.Pairs("private-trailer", "private-value"))
		return status.Error(codes.Unavailable, "private-cause "+name)
	})
	ctx, span := otel.Tracer("test").Start(f.ctx, "operation")
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+f.subject, "cookie", "private-cookie", "idempotency-key", "private-key", "x-private", "private-header", "baggage", "private-baggage")
	_, err := unary.Write(ctx, f.open(t, nil), []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: "private-key"}, serving)
	span.End()
	if status.Code(err) != codes.Unavailable || f.calls.Load() != 1 {
		t.Fatalf("expected one unavailable RPC, got %v", err)
	}
	md := <-got
	if !slices.Equal(md.Get("authorization"), []string{"Bearer " + f.delegated}) || !peer.AllowedMetadata(md, true) || len(md.Get("tracestate")) != 0 || len(md.Get("traceparent")) != 1 || !strings.Contains(md.Get("traceparent")[0], span.SpanContext().TraceID().String()) {
		t.Fatal("wrong delegated credentials, trace context or unexpected metadata")
	}
	diagnostics := logs.String()
	var failureLine string
	for line := range strings.Lines(diagnostics) {
		if strings.Contains(line, `"msg":"delegated RPC failure"`) {
			failureLine = line
			break
		}
	}
	assertFailureEvent(t, failureLine, spans.Ended(), map[string]string{
		"stage": "rpc", "kind": "write", "grpc_code": "Unavailable", "evidence": "owner", "target": "owner",
	})
	var detail strings.Builder
	_, _ = fmt.Fprintf(&detail, "%v %+v %#v %v", err, err, err, errors.Unwrap(err))
	for _, s := range spans.Started() {
		_, _ = fmt.Fprint(&detail, s.Name(), s.Status(), s.Attributes(), s.Events())
	}
	diagnostics += detail.String()
	for _, secret := range []string{"private-", f.subject, f.delegated} {
		if strings.Contains(diagnostics, secret) {
			t.Fatal("private data escaped into diagnostics")
		}
	}
}

func TestFailureDiagnostics(t *testing.T) {
	f := setup(t, func(context.Context, string) error { return status.Error(codes.Unknown, "private-cause") })
	target := f.open(t, nil)
	plainError := func(health.HealthClient, context.Context, *health.HealthCheckRequest, ...grpc.CallOption) (*health.HealthCheckResponse, error) {
		return nil, errors.New("private-cause")
	}
	invalidReply := func(health.HealthClient, context.Context, *health.HealthCheckRequest, ...grpc.CallOption) (*health.HealthCheckResponse, error) {
		return &health.HealthCheckResponse{Status: health.HealthCheckResponse_NOT_SERVING}, nil
	}
	for _, tc := range []struct {
		name   string
		target *unary.Target[health.HealthClient]
		scope  string
		invoke func(health.HealthClient, context.Context, *health.HealthCheckRequest, ...grpc.CallOption) (*health.HealthCheckResponse, error)
		want   map[string]string
	}{
		{"before_invoke", nil, "create", health.HealthClient.Check, map[string]string{"stage": "before_invoke", "kind": "read", "evidence": "local"}},
		{"exchange", target, "forbidden", health.HealthClient.Check, map[string]string{"stage": "exchange", "kind": "read", "evidence": "local", "target": "owner"}},
		{"rpc", target, "create", health.HealthClient.Check, map[string]string{"stage": "rpc", "kind": "read", "evidence": "none", "target": "owner", "grpc_code": "Unknown"}},
		{"plain_error", target, "create", plainError, map[string]string{"stage": "rpc", "kind": "read", "evidence": "none", "target": "owner"}},
		{"invalid_reply", target, "create", invalidReply, map[string]string{"stage": "invalid_reply", "kind": "read", "evidence": "none", "target": "owner"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spans := oteltest.RecordSpans(t)
			ctx, span := otel.Tracer("test").Start(f.ctx, "operation")
			var logs []string
			capture(t, func(line string) {
				if strings.Contains(line, `"msg":"delegated RPC failure"`) {
					logs = append(logs, line)
				}
			})
			_, err := unary.Read(ctx, tc.target, []string{tc.scope}, tc.invoke, &health.HealthCheckRequest{}, serving)
			span.End()
			if err == nil || len(logs) != 1 {
				t.Fatalf("got %v and %d failure logs", err, len(logs))
			}
			if tc.want["stage"] == "rpc" {
				st, ok := status.FromError(errors.Unwrap(err))
				if !ok || st.Code() != codes.Unknown || st.Message() != "Unknown" || strings.Contains(logs[0], "private-cause") {
					t.Fatal("expected a redacted Unknown status and log")
				}
			}
			assertFailureEvent(t, logs[0], spans.Ended(), tc.want)
		})
	}
}

func TestRefusalsBeforeClient(t *testing.T) {
	f := setup(t, func(context.Context, string) error { return nil })
	var calls int
	target := f.open(t, func(context.Context) { calls++ })
	invoke := func(ctx context.Context, tgt *unary.Target[health.HealthClient], scope string, stage unary.Stage) error {
		t.Helper()
		reply, err := unary.Write(ctx, tgt, []string{scope}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
		failure, ok := errors.AsType[*unary.CallError](err)
		if !ok || failure.Stage != stage || reply != nil || calls != 0 {
			t.Fatalf("got %v, %v, calls=%d, want refusal at %s", reply, err, calls, stage)
		}
		return err
	}
	err := invoke(f.ctx, new(unary.Target[health.HealthClient]), "create", unary.StageBeforeInvoke)
	if !errors.Is(err, identity.ErrConfig) {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/", nil)
	checkProblem(t, r, err, 500, "internal")
	if f.iss.TokenRequests.Load() != 0 {
		t.Fatal("exchanged a refused request")
	}
	t.Run("exhausted_reserve", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(f.ctx, budget.CallerReserve)
		defer cancel()
		if ctx.Err() != nil {
			t.Fatal("HTTP parent must be live at entry")
		}
		reply, err := unary.Write(ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
		failure, ok := errors.AsType[*unary.CallError](err)
		if !ok || failure.Stage != unary.StageExchange || reply != nil || f.iss.TokenRequests.Load() != 0 || calls != 0 {
			t.Fatalf("expected refusal at exchange, got %v, token requests=%d client calls=%d", err, f.iss.TokenRequests.Load(), calls)
		}
		checkProblem(t, r.WithContext(ctx), err, 504, "timeout")
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		capture(t, func(line string) {
			if strings.Contains(line, `"msg":"delegation exchange"`) && strings.Contains(line, `"outcome":"accepted"`) {
				cancel()
			}
		})
		err := invoke(ctx, target, "create", unary.StageBeforeInvoke)
		if status.Code(err) != codes.Canceled {
			t.Fatal(err)
		}
	})
	for _, tc := range []struct {
		name    string
		elapsed int64
		want    int
		code    string
	}{
		{"expired_delegate", 30, 503, "dependency_unavailable"},
		{"expired_subject", 600, 401, "unauthorized"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := f.iss.Clock.Load()
			defer f.iss.Clock.Store(now)
			capture(t, func(line string) {
				if strings.Contains(line, `"msg":"delegation exchange"`) && strings.Contains(line, `"outcome":"accepted"`) {
					f.iss.Clock.Add(tc.elapsed)
				}
			})
			err := invoke(f.ctx, target, "create", unary.StageBeforeInvoke)
			checkProblem(t, r, err, tc.want, tc.code)
		})
	}
}

func TestReceiverAndExpirySnapshot(t *testing.T) {
	f := setup(t, func(_ context.Context, name string) error {
		if name == "unauthorized" {
			return status.Error(codes.Unauthenticated, "denied")
		}
		return nil
	})
	call := func(target *unary.Target[health.HealthClient], name string) error {
		_, err := unary.Write(f.ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: name}, serving)
		return err
	}
	now := f.iss.Clock.Load()
	target := f.open(t, nil)
	liveErr := call(target, "unauthorized")
	expiredErr := call(f.open(t, func(context.Context) { f.iss.Clock.Add(61) }), "late")
	failure, ok := errors.AsType[*unary.CallError](expiredErr)
	if !ok || failure.Stage != unary.StageRPC || !failure.Expired || status.Code(expiredErr) != codes.Unauthenticated || f.received.Load() != 2 || f.calls.Load() != 1 {
		t.Fatalf("receiver did not reject stale token, err=%v received=%d calls=%d", expiredErr, f.received.Load(), f.calls.Load())
	}
	r := httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/", nil)
	checkProblem(t, r, liveErr, 503, "dependency_unavailable")
	f.iss.Clock.Add(600)
	checkProblem(t, r, expiredErr, 503, "dependency_unavailable")

	f.iss.Clock.Store(now)
	subjectExpiredErr := call(f.open(t, func(context.Context) { f.iss.Clock.Add(631) }), "subject_late")
	subFailure, ok := errors.AsType[*unary.CallError](subjectExpiredErr)
	if !ok || subFailure.Stage != unary.StageRPC || !subFailure.Expired || status.Code(subjectExpiredErr) != codes.Unauthenticated || f.received.Load() != 3 || f.calls.Load() != 1 {
		t.Fatalf("RPC with expired subject = %v, received=%d calls=%d", subjectExpiredErr, f.received.Load(), f.calls.Load())
	}
	checkProblem(t, r, subjectExpiredErr, 401, "unauthorized")
}

func TestMountedCancellation(t *testing.T) {
	f := setup(t, func(_ context.Context, service string) error {
		if service == "ready" {
			return nil
		}
		return status.Error(codes.Canceled, "canceled")
	})
	target := f.open(t, nil)
	if _, err := unary.Read(f.ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: "ready"}, serving); err != nil {
		t.Fatal(err)
	}
	before := f.calls.Load()
	spans := oteltest.RecordSpans(t)
	mux := http.NewServeMux()
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	mux.HandleFunc("POST /{stop}", func(w http.ResponseWriter, r *http.Request) {
		_, err := unary.Write(r.Context(), target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
		if status.Code(err) != codes.Canceled {
			t.Errorf("got %v, want Canceled", err)
		}
		if r.PathValue("stop") == "cancel" {
			cancel()
			untouched := httptest.NewRecorder()
			unary.Policy("create").Problem(r.Context(), untouched, err)
			if untouched.Body.Len() != 0 || untouched.Code != 200 || len(untouched.Header()) != 0 {
				t.Error("canceled caller got response")
			}
		}
		<-r.Context().Done()
		unary.Policy("create").Problem(r.Context(), w, err)
	})
	srv, err := web.New(web.LocalServer(service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 500, MaxBytes: 4096, MaxConcurrent: 2}), mux)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/cancel", nil))
	assertProblem(t, w, 499, "request_canceled")
	ended := spans.Ended()
	if len(ended) == 0 || ended[len(ended)-1].Status().Description != "outcome_unknown" {
		t.Fatal("cancellation hid the unconfirmed owner write")
	}
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/deadline", nil))
	assertProblem(t, w, 500, "outcome_unknown")
	if calls := f.calls.Load() - before; calls != 2 {
		t.Fatalf("expected two RPCs, got %d", calls)
	}
}

func TestConcurrentCalls(t *testing.T) {
	both := make(chan struct{})
	var arrived atomic.Int32
	f := setup(t, func(ctx context.Context, name string) error {
		caller, ok := delegation.Caller(ctx)
		if !ok || caller.Access.Subject != name {
			t.Error("wrong delegated caller")
		}
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
		case <-ctx.Done():
			return ctx.Err()
		}
		if name == "private-user" {
			peer.MarkUncommitted(ctx)
		}
		return status.Error(codes.Unavailable, "busy")
	})
	claims := f.iss.Claims("at+jwt")
	claims["sub"] = "other"
	raw := f.iss.Sign(t, claims)
	other := bearertest.AuthenticatedContext(t, f.iss.Trust(t), identity.Profile{ClientID: "web", Audience: "api"}, "read", raw)
	claims["aud"], claims["client_id"], claims["azp"], claims["scope"] = "owner-rpc", "portal", "portal", "create"
	delegated := f.iss.Sign(t, claims)
	f.iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		if r.PostFormValue("subject_token") == raw {
			tokenReply(w, delegated)
			return
		}
		tokenReply(w, f.delegated)
	})
	target := f.open(t, nil)
	var wg sync.WaitGroup
	for name, ctx := range map[string]context.Context{"private-user": f.ctx, "other": other} {
		wg.Go(func() {
			reply, err := unary.Write(ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: name}, serving)
			failure, ok := errors.AsType[*unary.CallError](err)
			if reply != nil || !ok || status.Code(err) != codes.Unavailable || failure.OwnerConfirmedUncommitted != (name == "private-user") {
				t.Errorf("unexpected concurrent result for %q: %v, %v", name, reply, err)
			}
		})
	}
	wg.Wait()
	if arrived.Load() != 2 {
		t.Fatalf("expected two executions, got %d", arrived.Load())
	}
}

func TestOwnerReserveBeforeWriteDispatch(t *testing.T) {
	f := setup(t, func(context.Context, string) error { return nil })
	f.dest.MinWriteBudget = 600 * time.Millisecond
	target := f.open(t, nil)
	attempt := func(t *testing.T, ctx context.Context, exchanges int32, wantBudgetCheck string) {
		t.Helper()
		spans := oteltest.RecordSpans(t)
		ctx, span := otel.Tracer("test").Start(ctx, "operation")
		var failureLog string
		capture(t, func(line string) {
			if strings.Contains(line, `"msg":"delegated RPC failure"`) {
				failureLog = line
			}
		})
		reply, err := unary.Write(ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
		span.End()
		failure, ok := errors.AsType[*unary.CallError](err)
		if !ok || failure.Stage != unary.StageBeforeInvoke || status.Code(err) != codes.DeadlineExceeded || reply != nil || f.iss.TokenRequests.Load() != exchanges || f.received.Load() != 0 {
			t.Fatalf("write: %v, exchanges=%d, received=%d", err, f.iss.TokenRequests.Load(), f.received.Load())
		}
		checkProblem(t, httptest.NewRequestWithContext(ctx, http.MethodPost, "/", nil), err, 504, "timeout")
		want := map[string]string{
			"stage": "before_invoke", "kind": "write", "grpc_code": "DeadlineExceeded", "evidence": "local", "target": "owner",
		}
		if wantBudgetCheck != "" {
			want["reason"] = "insufficient_owner_budget"
			want["budget_check"] = wantBudgetCheck
		}
		assertFailureEvent(t, failureLog, spans.Ended(), want)
	}
	t.Run("canceled_before_exchange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(f.ctx, 350*time.Millisecond)
		cancel()
		_, err := unary.Write(ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
		if status.Code(err) != codes.Canceled || f.iss.TokenRequests.Load() != 0 {
			t.Fatalf("canceled write: %v, exchanges=%d", err, f.iss.TokenRequests.Load())
		}
	})
	t.Run("deadline_exhausted", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(f.ctx, budget.CallerReserve)
		defer cancel()
		attempt(t, ctx, 0, "")
	})
	t.Run("before_exchange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(f.ctx, 350*time.Millisecond)
		defer cancel()
		attempt(t, ctx, 0, "before_exchange")
	})
	t.Run("only_reserves_remain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), budget.CallerReserve+f.dest.MinWriteBudget)
			defer cancel()
			attempt(t, ctx, 0, "before_exchange")
		})
	})
	t.Run("after_exchange", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(f.ctx, time.Second)
		defer cancel()
		end, _ := ctx.Deadline()
		f.iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
			cutoff, release := context.WithDeadline(r.Context(), end.Add(-600*time.Millisecond))
			defer release()
			<-cutoff.Done()
			tokenReply(w, f.delegated)
		})
		attempt(t, ctx, 1, "after_exchange")
	})
	read, finish := context.WithTimeout(f.ctx, 600*time.Millisecond)
	defer finish()
	reply, err := unary.Read(read, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
	if err != nil || reply.GetStatus() != health.HealthCheckResponse_SERVING || f.received.Load() != 1 {
		t.Fatalf("short read: %v, %v", reply, err)
	}
}

func TestSharedDeadline(t *testing.T) {
	received := make(chan time.Time, 1)
	f := setup(t, func(ctx context.Context, _ string) error {
		deadline, _ := ctx.Deadline()
		received <- deadline
		return nil
	})
	f.dest.MinWriteBudget = 600 * time.Millisecond
	waited := make(chan time.Time, 1)
	f.iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		pause, stop := context.WithTimeout(r.Context(), 2*budget.CallerReserve)
		defer stop()
		<-pause.Done()
		waited <- time.Now()
		tokenReply(w, f.delegated)
	})
	deadline := time.Now().Add(1500 * time.Millisecond)
	ctx, cancel := context.WithDeadline(f.ctx, deadline)
	defer cancel()
	want := deadline.Add(-budget.CallerReserve)
	target := f.open(t, func(stage context.Context) {
		end, ok := stage.Deadline()
		if !ok || !end.Equal(want) || time.Until(end) > time.Second*3/2-3*budget.CallerReserve {
			t.Errorf("unexpected RPC deadline %v, want %v", end, want)
		}
	})
	reply, err := unary.Write(ctx, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{}, serving)
	if err != nil || reply.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("got %v, %v", reply, err)
	}
	if end := <-received; end.Before(want.Add(-budget.CallerReserve/2)) || !end.After(<-waited) {
		t.Fatalf("receiver deadline %v lost caller reserve twice, want near %v", end, want)
	}
}
