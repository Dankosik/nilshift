package delegation_test

import (
	"bytes"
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

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func captureLogs(t testing.TB) *syncLogBuffer {
	t.Helper()
	buf := &syncLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(service.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func TestServerReadinessRequiresTrustOnlyForUserMethods(t *testing.T) {
	broken := bearertest.NewTrustServer(t, http.NotFound)
	for _, tc := range []struct {
		methods delegation.PeerPolicy
		ready   bool
	}{
		{delegation.PeerPolicy{Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}}, true},
		{delegation.PeerPolicy{ClientID: "portal-api", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}, false},
	} {
		guard, err := delegation.NewServer(broken, delegation.ServerConfig{
			Audience: "target-rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": tc.methods},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := guard.Ready(t.Context()); (err == nil) != tc.ready {
			t.Fatalf("want ready=%t, got %v", tc.ready, err)
		}
	}
}

func TestNewServerAndExchangerValidation(t *testing.T) {
	trust := bearertest.NewTrustServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}, func(c *identity.Config) {
		c.MaxBytes = 4096
	})

	if _, ok := delegation.Caller(t.Context()); ok {
		t.Fatal("empty context reported verified caller")
	}
	var zeroServer delegation.Server
	if zeroServer.AllowedPeers() != nil {
		t.Fatal("zero server returned peers")
	}
	if _, err := zeroServer.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Op"}, func(context.Context, any) (any, error) {
		return nil, nil
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("zero server interceptor = %v, want PermissionDenied", err)
	}

	var zeroEx delegation.Exchanger
	if zeroEx.HasTarget("inv") {
		t.Fatal("zero exchanger reported configured target")
	}
	if _, err := zeroEx.Exchange(t.Context(), "invitations", "invitations.get"); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("zero exchanger = %v, want ErrUnavailable", err)
	}

	for name, cfg := range map[string]delegation.ServerConfig{
		"empty_peers":   {},
		"wildcard_peer": {Peers: map[string]delegation.PeerPolicy{"*.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}}}},
		"empty_methods": {Peers: map[string]delegation.PeerPolicy{"portal.test": {}}},
		"bad_method":    {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"relative": delegation.ServiceOnly}}}},
		"bad_grant":     {Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.Grant(99)}}}},
		"missing_aud":   {Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}}},
		"missing_cid":   {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}}},
		"dup_client_id": {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{
			"a.test": {ClientID: "shared", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}},
			"b.test": {ClientID: "shared", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}},
		}},
		"svc_only_cid": {Peers: map[string]delegation.PeerPolicy{
			"probe.test": {ClientID: "stray", Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
		}},
	} {
		t.Run("server/"+name, func(t *testing.T) {
			if _, err := delegation.NewServer(trust, cfg); err == nil {
				t.Fatalf("accepted invalid ServerConfig %s", name)
			}
		})
	}
	if _, err := delegation.NewServer(nil, delegation.ServerConfig{
		Audience: "invitations-rpc",
		Peers:    map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}}},
	}); err == nil {
		t.Fatal("accepted RequiresUser without trust source")
	}

	serviceOnly, err := delegation.NewServer(nil, delegation.ServerConfig{
		Peers: map[string]delegation.PeerPolicy{
			"probe.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
		},
	})
	if err != nil {
		t.Fatalf("ServiceOnly without trust failed: %v", err)
	}
	peers := serviceOnly.AllowedPeers()
	peers[0] = "mutated.test"
	if got := serviceOnly.AllowedPeers(); len(got) != 1 || got[0] != "probe.test" {
		t.Fatalf("AllowedPeers aliased internal slice: %v", got)
	}

	for name, cfg := range map[string]delegation.ExchangerConfig{
		"empty_targets":     {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096},
		"blank_name":        {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{" ": {Audience: "inv"}}},
		"empty_aud":         {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {}}},
		"bad_aud_scope":     {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "a b"}}},
		"openid_aud_scope":  {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "openid"}}},
		"offline_aud_scope": {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Targets: map[string]delegation.Target{"inv": {Audience: "inv", AudienceScope: "offline_access"}}},
	} {
		t.Run("exchanger/"+name, func(t *testing.T) {
			if _, err := delegation.NewExchanger(trust, cfg); err == nil {
				t.Fatalf("accepted invalid ExchangerConfig %s", name)
			}
		})
	}
	const exchangerSecret = "portal-secret"
	exCfg := delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: exchangerSecret, Timeout: time.Second, MaxBytes: 4096,
		Targets: map[string]delegation.Target{"inv": {Audience: "invitations-rpc"}},
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", exCfg, exCfg, exCfg), exchangerSecret) {
		t.Fatal("ExchangerConfig leaked secret in formatting")
	}
	ex, err := delegation.NewExchanger(trust, exCfg)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", ex, ex, ex), exchangerSecret) {
		t.Fatal("Exchanger leaked secret in formatting")
	}
	var logBuf bytes.Buffer
	var nilEx *delegation.Exchanger
	service.NewLogger(&logBuf).Info("delegation_redaction",
		slog.Any("ex", ex),
		slog.Any("nil_ex", nilEx),
		slog.Any("cfg", exCfg),
	)
	if !strings.Contains(logBuf.String(), `"ex":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"nil_ex":"[redacted]"`) ||
		!strings.Contains(logBuf.String(), `"cfg":"[redacted]"`) ||
		strings.Contains(logBuf.String(), exchangerSecret) {
		t.Fatalf("delegation slog redaction failed: %s", logBuf.String())
	}
	if !ex.HasTarget("inv") || ex.HasTarget("missing") {
		t.Fatal("HasTarget did not match configured targets")
	}
	if _, err := ex.Exchange(t.Context(), "unknown", "invitations.get"); !errors.Is(err, delegation.ErrExchangeDenied) {
		t.Fatalf("unknown target = %v, want ErrExchangeDenied", err)
	}
}

func TestDelegationClientIDValidation(t *testing.T) {
	trust := bearertest.NewIssuer(t).Trust(t)
	for _, tc := range []struct {
		name     string
		clientID string
		wantErr  error
	}{
		{name: "accepted", clientID: "Portal-api.1"},
		{name: "leading_space", clientID: " Portal-api.1", wantErr: identity.ErrConfig},
		{name: "interior_space", clientID: "Portal api", wantErr: identity.ErrConfig},
		{name: "interior_unicode_space", clientID: "Portal\u00a0api", wantErr: identity.ErrConfig},
		{name: "interior_tab", clientID: "Portal\tapi", wantErr: identity.ErrConfig},
		{name: "trailing_space", clientID: "Portal-api.1 ", wantErr: identity.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := delegation.NewServer(trust, delegation.ServerConfig{
				Audience: "invitations rpc",
				Peers: map[string]delegation.PeerPolicy{
					"portal.test": {ClientID: tc.clientID, Methods: map[string]delegation.Grant{"/svc/Write": delegation.RequiresUser}},
				},
			})
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("NewServer = %v, want %v", err, tc.wantErr)
			}
			_, err = delegation.NewExchanger(trust, delegation.ExchangerConfig{
				ClientID: tc.clientID, ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096,
				Targets: map[string]delegation.Target{"inv": {Audience: "invitations rpc"}},
			})
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("NewExchanger = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDelegationEndToEndOverMTLS(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	var gotExchangeScope atomic.Value
	releaseCerts := make(chan struct{})
	t.Cleanup(func() { close(releaseCerts) })

	iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		rawScope := r.PostForm.Get("scope")
		gotExchangeScope.Store(rawScope)
		grantedScopes := make([]string, 0, 2)
		for s := range strings.SplitSeq(rawScope, " ") {
			if s != "" && s != "aud-target-rpc" {
				grantedScopes = append(grantedScopes, s)
			}
		}
		nowSec := iss.Clock.Load()
		tok, err := iss.SignToken(map[string]any{
			"iss": iss.URL, "aud": r.PostForm.Get("audience"),
			"client_id": "portal-api", "azp": "portal-api",
			"sub": "user-1", "sid": "sess-1", "jti": "jti-2",
			"scope": strings.Join(grantedScopes, " "), "iat": nowSec, "exp": nowSec + 30,
		})
		if err != nil {
			t.Errorf("sign token: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.MarshalWrite(w, map[string]any{
			"access_token":      tok,
			"token_type":        "Bearer",
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})

	serverTrust := iss.Trust(t, func(c *identity.Config) {
		c.RefreshInterval = 5 * time.Second
		c.MaxAge = time.Hour
	})

	guard, err := delegation.NewServer(serverTrust, delegation.ServerConfig{
		Audience: "target-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "portal-api",
				Methods:  map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.RequiresUser},
			},
			"other.test": {
				ClientID: "other-api",
				Methods:  map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.RequiresUser},
			},
			"probe.test": {
				Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test", "other.test", "probe.test")
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	spans := oteltest.RecordSpans(t)
	srv, err := peer.NewTLSServer(service.Server{
		ListenOn: addr, TimeoutMillis: 250, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peertest.TLSFiles(dir, "server"), guard.AllowedPeers(), func(*grpc.Server) {}, peer.WithUnaryInterceptors(
		guard.UnaryServerInterceptor(),
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
			if id, _ := peer.Identity(ctx); id == "portal.test" {
				c, ok := delegation.Caller(ctx)
				if !ok || c.Peer != "portal.test" || c.Access.ClientID != "portal-api" || c.Access.Subject != "user-1" || !c.Access.HasScope("items.write") {
					return nil, status.Error(codes.Internal, "missing verified delegation")
				}
			}
			return handle(ctx, req)
		},
	))
	if err != nil {
		t.Fatal(err)
	}
	logs := captureLogs(t)
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(t.Context()) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	portalTrust := iss.Trust(t, func(c *identity.Config) {
		c.MaxAge = time.Hour
		c.Timeout = time.Second
	})

	ex, err := delegation.NewExchanger(portalTrust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"target": {Audience: "target-rpc", AudienceScope: "aud-target-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	nowSec := iss.Clock.Load()
	subjectTok := iss.Sign(t, map[string]any{
		"iss": iss.URL, "aud": "portal-api", "client_id": "web", "azp": "web",
		"sub": "user-1", "sid": "sess-1", "jti": "jti-1",
		"scope": "items.read items.write", "iat": nowSec - 5, "exp": nowSec + 120,
	})
	authedCtx := bearertest.AuthenticatedContext(t, portalTrust, identity.Profile{ClientID: "web", Audience: "portal-api"}, "items.read", subjectTok)
	creds, err := ex.Exchange(authedCtx, "target", "items.write")
	if err != nil {
		t.Fatalf("exchange failed: %v", err)
	}
	if got, _ := gotExchangeScope.Load().(string); got != "items.write aud-target-rpc" {
		t.Fatalf("exchange scope = %q, want %q", got, "items.write aud-target-rpc")
	}

	dial := func(role string) *grpc.ClientConn {
		t.Helper()
		clientCfg := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		conn, err := rpcclient.ConnectTLS("target", clientCfg, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, peertest.TLSFiles(dir, role), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	probeClient := health.NewHealthClient(dial("probe.test"))
	portalClient := health.NewHealthClient(dial("portal.test"))
	otherClient := health.NewHealthClient(dial("other.test"))

	t.Run("service_only_probe", func(t *testing.T) {
		if resp, err := probeClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("ServiceOnly probe failed: %v, %v", resp, err)
		}
		if _, err := probeClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("ServiceOnly accepted delegation credentials: %v", err)
		}
	})

	t.Run("delegated_portal_call", func(t *testing.T) {
		if resp, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("delegated portal call failed: %v, %v", resp, err)
		}
		if _, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("missing user token returned %v, want PermissionDenied", err)
		}
		rawFwd := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+subjectTok))
		if _, err := portalClient.Check(rawFwd, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("forwarded subject token returned %v, want Unauthenticated", err)
		}
	})

	t.Run("mismatched_peer_replay", func(t *testing.T) {
		if _, err := otherClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(creds)); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("mismatched peer replaying portal credentials returned %v, want Unauthenticated", err)
		}
	})

	unknownKeyRaw := iss.SignWithKID(t, "k-unknown", map[string]any{
		"iss": iss.URL, "aud": "target-rpc", "client_id": "portal-api", "azp": "portal-api",
		"sub": "user-1", "sid": "sess-1", "jti": "jti-jwks", "scope": "items.write",
		"iat": nowSec, "exp": nowSec + 30,
	})
	unknownCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+unknownKeyRaw))

	checkSourceFailure := func(t *testing.T, outcome string) {
		t.Helper()
		logged := logs.String()
		if strings.Contains(logged, unknownKeyRaw) {
			t.Fatal("logged delegated token")
		}
		var matches int
		for line := range strings.SplitSeq(logged, "\n") {
			if strings.Contains(line, `"msg":"delegated authentication"`) &&
				strings.Contains(line, `"outcome":"`+outcome+`"`) &&
				strings.Contains(line, `"peer":"portal.test"`) &&
				strings.Contains(line, `"method":"`+health.Health_Check_FullMethodName+`"`) {
				matches++
			}
		}
		if matches != 1 {
			t.Errorf("got %d delegated authentication logs for %s, want one with peer and method", matches, outcome)
		}
		want := attribute.NewSet(attribute.String("outcome", outcome), attribute.String("peer", "portal.test"),
			attribute.String("method", health.Health_Check_FullMethodName))
		var events int
		for _, span := range spans.Started() {
			for _, event := range span.Events() {
				if event.Name == "delegated authentication" {
					attrs := attribute.NewSet(slices.Clone(event.Attributes)...)
					if attrs.Equals(&want) {
						events++
					}
				}
			}
		}
		if events != 1 {
			t.Errorf("got %d delegated authentication events for %s, want one with peer and method", events, outcome)
		}
	}

	t.Run("receiver_jwks_outage", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		t.Cleanup(func() { iss.SetCertsHandler(nil) })
		iss.Clock.Add(5)
		iss.SetCertsHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		logs.Reset()
		var trailer metadata.MD
		if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&trailer)); status.Code(err) != codes.Unavailable || !peer.Uncommitted(trailer) {
			t.Fatalf("receiver JWKS outage returned %v trailer=%v, want Unavailable+uncommitted", err, trailer)
		}
		var unavailableCount int64
		for _, dp := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total") {
			if reason, ok := dp.Attributes.Value(attribute.Key("access.reason")); ok && reason.AsString() == "source_unavailable" {
				unavailableCount += dp.Value
			}
		}
		if unavailableCount != 1 {
			t.Fatalf("auth_source_errors_total{access.reason=source_unavailable} = %d, want 1", unavailableCount)
		}
		checkSourceFailure(t, "source_unavailable")
	})

	t.Run("receiver_jwks_timeout", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		t.Cleanup(func() { iss.SetCertsHandler(nil) })
		iss.Clock.Add(5)
		iss.SetCertsHandler(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-releaseCerts:
			}
		})
		logs.Reset()
		var timeoutTrailer metadata.MD
		if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&timeoutTrailer)); status.Code(err) != codes.DeadlineExceeded || !peer.Uncommitted(timeoutTrailer) {
			t.Fatalf("receiver JWKS timeout returned %v trailer=%v, want DeadlineExceeded+uncommitted", err, timeoutTrailer)
		}
		var timeoutCount int64
		for _, dp := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total") {
			if reason, ok := dp.Attributes.Value(attribute.Key("access.reason")); ok && reason.AsString() == "source_timeout" {
				timeoutCount += dp.Value
			}
		}
		if timeoutCount != 1 {
			t.Fatalf("auth_source_errors_total{access.reason=source_timeout} = %d, want 1", timeoutCount)
		}
		checkSourceFailure(t, "source_timeout")
	})
}

func TestWriteRPCProblems(t *testing.T) {
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != wantHTTP || p.Code != wantCode {
			t.Fatalf("got HTTP %d status %d %s, want %d %s", w.Code, p.Status, p.Code, wantHTTP, wantCode)
		}
		wantChallenge := ""
		if wantHTTP == http.StatusUnauthorized {
			wantChallenge = "Bearer"
		}
		if got := w.Header().Get("WWW-Authenticate"); got != wantChallenge {
			t.Fatalf("got WWW-Authenticate %q, want %q", got, wantChallenge)
		}
	}

	for _, tc := range []struct {
		name     string
		err      error
		wantHTTP int
		wantCode string
	}{
		{"missing_subject", delegation.ErrMissingSubject, 500, "internal"},
		{"expired", identity.ErrExpired, 401, "unauthorized"},
		{"invalid", identity.ErrInvalid, 401, "unauthorized"},
		{"scope_denied", delegation.ErrScopeDenied, 403, "forbidden"},
		{"exchange_denied", delegation.ErrExchangeDenied, 403, "forbidden"},
		{"invalid_reply", delegation.ErrInvalidReply, 502, "invalid_reply"},
		{"timeout", context.DeadlineExceeded, 504, "timeout"},
		{"canceled_live_parent", context.Canceled, 503, "dependency_unavailable"},
		{"unavailable", identity.ErrUnavailable, 503, "dependency_unavailable"},
	} {
		t.Run("exchange/"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			delegation.WriteExchangeProblem(w, r, tc.err)
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("exchange/parent_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		delegation.WriteExchangeProblem(w, r, context.Canceled)
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote response: %s", w.Body.String())
		}
	})

	var none delegation.RPCEvidence
	expired := delegation.RPCEvidence{Expired: true}
	uncommitted := delegation.RPCEvidence{OwnerConfirmedUncommitted: true}
	local := delegation.RPCEvidence{BeforeDispatch: true}
	for _, tc := range []struct {
		name     string
		op       delegation.RPCOperation
		code     codes.Code
		facts    delegation.RPCEvidence
		wantHTTP int
		wantCode string
	}{
		{"write/invalid_arg", delegation.WriteOperation, codes.InvalidArgument, none, 400, "invalid_request"},
		{"write/denied", delegation.WriteOperation, codes.PermissionDenied, none, 403, "forbidden"},
		{"write/unspecified_precondition", delegation.WriteOperation, codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"write/unauth_live", delegation.WriteOperation, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"write/unauth_expired", delegation.WriteOperation, codes.Unauthenticated, expired, 401, "unauthorized"},
		{"write/unavail_uncommitted", delegation.WriteOperation, codes.Unavailable, uncommitted, 503, "dependency_unavailable"},
		{"write/unavail_unknown", delegation.WriteOperation, codes.Unavailable, none, 500, "outcome_unknown"},
		{"write/exhausted_uncommitted", delegation.WriteOperation, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"write/exhausted_unknown", delegation.WriteOperation, codes.ResourceExhausted, none, 500, "outcome_unknown"},
		{"write/deadline_uncommitted", delegation.WriteOperation, codes.DeadlineExceeded, uncommitted, 504, "timeout"},
		{"write/deadline_unknown", delegation.WriteOperation, codes.DeadlineExceeded, none, 500, "outcome_unknown"},
		{"write/canceled_live", delegation.WriteOperation, codes.Canceled, none, 500, "outcome_unknown"},
		{"write/canceled_uncommitted", delegation.WriteOperation, codes.Canceled, uncommitted, 500, "internal"},
		{"write/internal_uncommitted", delegation.WriteOperation, codes.Internal, uncommitted, 500, "internal"},
		{"write/internal", delegation.WriteOperation, codes.Internal, none, 500, "outcome_unknown"},
		{"write/unknown_status", delegation.WriteOperation, codes.Unknown, uncommitted, 500, "outcome_unknown"},
		{"write/local_refusal", delegation.WriteOperation, codes.DeadlineExceeded, local, 504, "timeout"},
		{"read/invalid_arg", delegation.ReadOperation, codes.InvalidArgument, none, 400, "invalid_request"},
		{"read/denied", delegation.ReadOperation, codes.PermissionDenied, none, 403, "forbidden"},
		{"read/not_found", delegation.ReadOperation, codes.NotFound, none, 404, "not_found"},
		{"read/unauth_live", delegation.ReadOperation, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"read/unauth_expired", delegation.ReadOperation, codes.Unauthenticated, expired, 401, "unauthorized"},
		{"read/unavailable", delegation.ReadOperation, codes.Unavailable, none, 503, "dependency_unavailable"},
		{"read/exhausted_uncommitted", delegation.ReadOperation, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"read/exhausted_oversize", delegation.ReadOperation, codes.ResourceExhausted, none, 502, "invalid_reply"},
		{"read/deadline", delegation.ReadOperation, codes.DeadlineExceeded, none, 504, "timeout"},
		{"read/canceled_live", delegation.ReadOperation, codes.Canceled, none, 500, "internal"},
		{"read/internal", delegation.ReadOperation, codes.Internal, none, 500, "internal"},
		{"formatter/zero_operation", "", codes.Unavailable, none, 500, "outcome_unknown"},
		{"formatter/unknown_operation", "other", codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"formatter/read_unknown_status", delegation.ReadOperation, codes.Unknown, none, 500, "internal"},
		{"formatter/local_exhausted", delegation.WriteOperation, codes.ResourceExhausted, local, 502, "invalid_reply"},
		{"formatter/local_exhausted_with_confirmation", delegation.WriteOperation, codes.ResourceExhausted, delegation.RPCEvidence{BeforeDispatch: true, OwnerConfirmedUncommitted: true}, 503, "dependency_unavailable"},
		{"formatter/local_unavailable", delegation.WriteOperation, codes.Unavailable, local, 503, "dependency_unavailable"},
		{"formatter/local_internal", delegation.WriteOperation, codes.Internal, local, 500, "internal"},
		{"formatter/local_canceled", delegation.WriteOperation, codes.Canceled, local, 500, "internal"},
		{"formatter/local_unknown_status", delegation.WriteOperation, codes.Unknown, local, 500, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			delegation.WriteRPCProblem(w, r, status.Error(tc.code, tc.code.String()), tc.op, tc.facts)
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	for _, op := range []delegation.RPCOperation{delegation.ReadOperation, delegation.WriteOperation} {
		t.Run(string(op)+"/canceled_parent", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
			delegation.WriteRPCProblem(w, r, status.Error(codes.Canceled, "Canceled"), op, none)
			if w.Body.Len() != 0 {
				t.Fatalf("canceled parent wrote response: %s", w.Body.String())
			}
		})
	}
}
