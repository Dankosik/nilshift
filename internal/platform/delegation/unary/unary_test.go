package unary_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func exchanger(t *testing.T, trust *identity.Trust) *delegation.Exchanger {
	t.Helper()
	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal", ClientSecret: "private-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"owner": {Audience: "owner-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return ex
}

func destination(dir, addr string) unary.Destination {
	return unary.Destination{
		Name: "owner", ServerName: "server.test", TLS: peertest.TLSFiles(dir, "portal.test"),
		Caller: rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096},
		Target: rpcclient.Target{Target: addr, TimeoutMillis: 3000},
	}
}

func TestOpen(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	ex := exchanger(t, iss.Trust(t))
	d := destination(peertest.WriteStandardPKI(t, time.Now(), "portal.test"), "127.0.0.1:8081")
	missing, noTLS, noBudget := d, d, d
	missing.Name = "other"
	noTLS.ServerName = ""
	noBudget.Target.TimeoutMillis = 0
	for _, invalid := range []unary.Destination{missing, noTLS, noBudget} {
		if target, conn, err := unary.Open(ex, invalid, health.NewHealthClient); err == nil || conn != nil || target != nil {
			t.Fatal("invalid destination opened")
		}
	}
	if _, _, err := unary.Open[health.HealthClient](ex, d, nil); err == nil {
		t.Fatal("accepted missing constructor")
	}
	if _, _, err := unary.Open(ex, d, func(grpc.ClientConnInterface) health.HealthClient { return nil }); err == nil {
		t.Fatal("accepted missing client")
	}
	target, conn, err := unary.Open(ex, d, health.NewHealthClient)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if !target.Valid() || new(unary.Target[health.HealthClient]).Valid() || iss.TokenRequests.Load() != 0 {
		t.Fatal("unexpected target or exchange during startup")
	}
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
		Audience: "owner-rpc", Peers: map[string]delegation.PeerPolicy{
			"portal.test": {ClientID: "portal", Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.RequiresUser}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.dest = destination(dir, listener.Addr().String())
	_ = listener.Close()
	server, err := peer.NewTLSServer(service.Server{ListenOn: f.dest.Target.Target, TimeoutMillis: 3000, MaxConcurrent: 8, MaxBytes: 4096, ShutdownWaitMillis: 6000},
		peertest.TLSFiles(dir, "server"), guard.AllowedPeers(), func(*grpc.Server) {}, peer.WithUnaryInterceptors(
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
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(t.Context()) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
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
	unary.WriteProblem(w, r, err)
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
		kind      unary.Kind
		confirmed bool
		want      int
		code      string
	}{
		{"local", unary.BeforeInvoke, unary.WriteOperation, false, 504, "timeout"},
		{"possible", unary.RPC, unary.WriteOperation, false, 500, "outcome_unknown"},
		{"confirmed", unary.RPC, unary.WriteOperation, true, 504, "timeout"},
		{"read", unary.RPC, unary.ReadOperation, false, 504, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, cancel := context.WithTimeout(f.ctx, 600*time.Millisecond)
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
			reply, err := call(parent, target, []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: tc.name})
			failure, ok := errors.AsType[*unary.Failure](err)
			if reply != nil || !ok || status.Code(err) != codes.DeadlineExceeded || failure.Stage != tc.stage || failure.Kind != tc.kind || failure.Uncommitted != tc.confirmed {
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
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(fn))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

func TestDiagnosticsAndMetadata(t *testing.T) {
	var logs strings.Builder
	var mu sync.Mutex
	capture(t, func(line string) { mu.Lock(); defer mu.Unlock(); logs.WriteString(line) })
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
	_, err := unary.Write(ctx, f.open(t, nil), []string{"create"}, health.HealthClient.Check, &health.HealthCheckRequest{Service: "private-key"})
	span.End()
	if status.Code(err) != codes.Unavailable || f.calls.Load() != 1 {
		t.Fatalf("expected one unavailable RPC, got %v", err)
	}
	md := <-got
	if !slices.Equal(md.Get("authorization"), []string{"Bearer " + f.delegated}) || !peer.AllowedMetadata(md, true) || len(md.Get("tracestate")) != 0 || len(md.Get("traceparent")) != 1 || !strings.Contains(md.Get("traceparent")[0], span.SpanContext().TraceID().String()) {
		t.Fatal("wrong delegated credentials, trace context or unexpected metadata")
	}
	mu.Lock()
	diagnostics := logs.String()
	mu.Unlock()
	for _, field := range []string{`"msg":"delegated RPC failure"`, `"stage":"rpc"`, `"kind":"write"`, `"grpc_code":"Unavailable"`, `"evidence":"owner"`} {
		if !strings.Contains(diagnostics, field) {
			t.Errorf("missing log field %s", field)
		}
	}
	var detail strings.Builder
	_, _ = fmt.Fprintf(&detail, "%v %+v %#v %v", err, err, err, errors.Unwrap(err))
	want := attribute.NewSet(attribute.String("stage", "rpc"), attribute.String("kind", "write"), attribute.String("grpc_code", "Unavailable"), attribute.String("evidence", "owner"))
	var events int
	for _, s := range spans.Started() {
		_, _ = fmt.Fprint(&detail, s.Name(), s.Status(), s.Attributes(), s.Events())
		for _, event := range s.Events() {
			attrs := attribute.NewSet(slices.Clone(event.Attributes)...)
			if event.Name == "delegated RPC failure" && attrs.Equals(&want) {
				events++
			}
		}
	}
	if events != 1 {
		t.Errorf("recorded %d matching failure events, want one", events)
	}
	diagnostics += detail.String()
	for _, secret := range []string{"private-", f.subject, f.delegated} {
		if strings.Contains(diagnostics, secret) {
			t.Fatal("private data escaped into diagnostics")
		}
	}
}
