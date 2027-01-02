package delegation_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthserver "google.golang.org/grpc/health"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestCallerLogging(t *testing.T) {
	var out bytes.Buffer
	access := identity.Access{Subject: "private-subject", SID: "private-session"}
	correlation.NewLogger(&out).Info("decision", "access", access,
		"caller", delegation.VerifiedCaller{Peer: "private-peer", Access: access}, "outcome", "denied")
	if strings.Contains(out.String(), "private-") || !strings.Contains(out.String(), `"outcome":"denied"`) ||
		!strings.Contains(out.String(), `"caller":"[redacted]"`) || !strings.Contains(out.String(), `"access":"[redacted]"`) {
		t.Fatalf("caller representation: %s", out.String())
	}
}

func TestServerReadinessRequiresTrust(t *testing.T) {
	guard, err := delegation.NewServer(bearertest.NewTrustServer(t, http.NotFound), delegation.ServerConfig{
		Scopes:   map[string][]string{"/svc/Write": {"items.write"}},
		Audience: "target-rpc", Peers: map[string]delegation.PeerPolicy{
			"portal.test": {ClientID: "portal-api", Methods: []string{"/svc/Write"}},
			"probe.test":  {CheckHealth: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Ready(t.Context()); !errors.Is(err, identity.ErrUnavailable) {
		t.Fatalf("readiness %v", err)
	}
	peers := guard.AllowedPeers()
	peers[0] = "mutated.test"
	if got := guard.AllowedPeers(); !slices.Equal(got, []string{"portal.test", "probe.test"}) {
		t.Fatalf("allowed peers = %v", got)
	}
}

func TestDelegatedOwnerRequiresGrantedMethodsBeforeListen(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	trust := bearertest.NewIssuer(t).Trust(t)
	cfg := service.Server{ListenOn: listener.Addr().String(), TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	for _, method := range []string{"/svc/Unknown", health.Health_Check_FullMethodName} {
		methods := []string{method}
		guard, err := delegation.NewServer(trust, delegation.ServerConfig{
			Audience: "target-rpc",
			Peers:    map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal", Methods: methods}},
			Scopes:   map[string][]string{method: {"items.read"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		methods[0] = "/svc/Changed"
		server, err := guard.NewTLSServer(cfg, peertest.TLSFiles(dir, "server"), func(*grpc.Server) {})
		if err != nil {
			t.Fatal(err)
		}
		err = server.Serve(t.Context())
		if method == health.Health_Check_FullMethodName {
			if !errors.Is(err, peer.ErrListen) {
				t.Fatalf("registered method did not reach occupied listener: %v", err)
			}
		} else if d, ok := configerr.Details(err); !ok || d.Field != "AllowedMethods" {
			t.Fatalf("missing method did not fail before listen: %v", err)
		}
	}
}

func TestNewServerAndExchangerValidation(t *testing.T) {
	trust := bearertest.NewIssuer(t).Trust(t)

	if _, ok := delegation.Caller(t.Context()); ok {
		t.Fatal("empty context reported verified caller")
	}
	var zeroServer delegation.Server
	if zeroServer.AllowedPeers() != nil {
		t.Fatal("zero server returned peers")
	}
	if server, err := zeroServer.NewTLSServer(service.Server{}, peer.TLS{}, nil); server != nil || !errors.Is(err, configerr.ErrAssembly) {
		t.Fatalf("zero guard returned server %v, error %v", server, err)
	}
	if _, err := zeroServer.UnaryServerInterceptor()(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/svc/Op"}, func(context.Context, any) (any, error) {
		return nil, nil
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("zero server interceptor = %v, want PermissionDenied", err)
	}

	user := delegation.PeerPolicy{ClientID: "portal-api", Methods: []string{"/svc/Write"}}
	for name, cfg := range map[string]delegation.ServerConfig{
		"empty_peers":       {},
		"wildcard_peer":     {Audience: "rpc", Peers: map[string]delegation.PeerPolicy{"*.test": user}},
		"empty_methods":     {Audience: "rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": user, "empty.test": {}}},
		"bad_method":        {Audience: "rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "app", Methods: []string{"relative"}}}},
		"conflicting_probe": {Audience: "rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "app", CheckHealth: true, Methods: []string{health.Health_Check_FullMethodName}}}},
		"no_user":           {Peers: map[string]delegation.PeerPolicy{"probe.test": {CheckHealth: true}}},
		"missing_aud":       {Peers: map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: []string{"/svc/Write"}}}},
		"missing_cid":       {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{"portal.test": {Methods: []string{"/svc/Write"}}}},
		"dup_client_id": {Audience: "invitations-rpc", Peers: map[string]delegation.PeerPolicy{
			"a.test": {ClientID: "shared", Methods: []string{"/svc/Write"}},
			"b.test": {ClientID: "shared", Methods: []string{"/svc/Write"}},
		}},
		"svc_only_cid": {Audience: "rpc", Peers: map[string]delegation.PeerPolicy{
			"portal.test": user,
			"probe.test":  {ClientID: "stray", CheckHealth: true},
		}},
	} {
		t.Run("server/"+name, func(t *testing.T) {
			cfg.Scopes = map[string][]string{
				"/svc/Write": {"items.write"}, "relative": {"items.write"},
				health.Health_Check_FullMethodName: {"items.write"},
			}
			if _, err := delegation.NewServer(trust, cfg); err == nil {
				t.Fatalf("accepted invalid ServerConfig %s", name)
			}
		})
	}
	for name, scopes := range map[string]map[string][]string{
		"missing_scopes": nil,
		"missing_method": {"/svc/Other": {"items.write"}},
		"empty_scopes":   {"/svc/Write": {}},
		"invalid_scope":  {"/svc/Write": {"bad scope"}},
		"openid_scope":   {"/svc/Write": {"openid"}},
		"offline_scope":  {"/svc/Write": {"offline_access"}},
	} {
		t.Run("server/scopes/"+name, func(t *testing.T) {
			_, err := delegation.NewServer(trust, delegation.ServerConfig{
				Audience: "invitations-rpc",
				Peers:    map[string]delegation.PeerPolicy{"portal.test": user},
				Scopes:   scopes,
			})
			if got, _ := configerr.Diagnostic(err); got != "configuration_invalid component=identity field=Scopes reason=invalid" {
				t.Fatalf("NewServer(%s) = %q (%v)", name, got, err)
			}
		})
	}
	if _, err := delegation.NewServer(nil, delegation.ServerConfig{
		Scopes:   map[string][]string{"/svc/Write": {"items.write"}},
		Audience: "invitations-rpc",
		Peers:    map[string]delegation.PeerPolicy{"portal.test": {ClientID: "portal-api", Methods: []string{"/svc/Write"}}},
	}); err == nil {
		t.Fatal("accepted RequiresUser without trust source")
	}

	for name, cfg := range map[string]delegation.ExchangerConfig{
		"blank_name": {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: " ", Audience: "inv"},
		"empty_aud":  {ClientID: "portal-api", ClientSecret: "s", Timeout: time.Second, MaxBytes: 4096, Name: "inv"},
	} {
		t.Run("exchanger/"+name, func(t *testing.T) {
			if _, err := delegation.NewExchanger(t.Context(), trust, cfg); err == nil {
				t.Fatalf("accepted invalid ExchangerConfig %s", name)
			}
		})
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
				Scopes:   map[string][]string{"/svc/Write": {"items.write"}},
				Audience: "invitations rpc",
				Peers: map[string]delegation.PeerPolicy{
					"portal.test": {ClientID: tc.clientID, Methods: []string{"/svc/Write"}},
				},
			})
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("NewServer = %v, want %v", err, tc.wantErr)
			}
			_, err = delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
				ClientID: tc.clientID, ClientSecret: "secret", Timeout: time.Second, MaxBytes: 4096,
				Name: "inv", Audience: "invitations rpc",
			})
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("NewExchanger = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDelegationOnHost(t *testing.T) {
	issuer := bearertest.NewIssuer(t)
	const method = health.Health_List_FullMethodName
	guard, err := delegation.NewServer(issuer.Trust(t), delegation.ServerConfig{
		Audience: "target-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {ClientID: "portal-api", Methods: []string{method}},
			"probe.test":  {CheckHealth: true},
		},
		Scopes: map[string][]string{method: {"items.read", "items.write"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test", "probe.test", "outside.test")
	transport, err := peertest.TLSFiles(dir, "server").ServerCredentials(append(guard.AllowedPeers(), "outside.test"))
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	observe := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == method {
			calls.Add(1)
			c, ok := delegation.Caller(ctx)
			if !ok || c.Peer != "portal.test" || c.Access.Subject != "user-1" || c.Access.ClientID != "portal-api" {
				return nil, status.Error(codes.Internal, "missing verified delegation")
			}
		}
		return next(ctx, req)
	}
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		health.RegisterHealthServer(g, healthserver.NewServer())
	}, grpc.Creds(transport), grpc.ChainUnaryInterceptor(guard.UnaryServerInterceptor(), observe))
	dial := func(name string) health.HealthClient {
		t.Helper()
		conn, err := rpcclient.ConnectWorkerTLS("target", 4096, rpcclient.Target{Target: addr, TimeoutMillis: 3000}, peertest.TLSFiles(dir, name), "server.test")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return health.NewHealthClient(conn)
	}
	token := func(client, audience, scopes string) context.Context {
		claims := issuer.Claims("at+jwt")
		claims["sub"], claims["client_id"], claims["azp"] = "user-1", client, client
		claims["aud"], claims["scope"] = audience, scopes
		return metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+issuer.Sign(t, claims))
	}
	portal, probe := dial("portal.test"), dial("probe.test")
	valid := token("portal-api", "target-rpc", "items.read items.write")
	if _, err := portal.List(valid, &health.HealthListRequest{}); err != nil {
		t.Fatalf("delegated lookup: %v", err)
	}
	if _, err := probe.Check(t.Context(), &health.HealthCheckRequest{}); err != nil {
		t.Fatalf("probe health: %v", err)
	}
	if _, err := portal.Check(valid, &health.HealthCheckRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ungranted probe: %v", err)
	}
	if _, err := probe.Check(valid, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("probe accepted credentials: %v", err)
	}
	for _, tc := range []struct {
		name   string
		client health.HealthClient
		ctx    context.Context
		want   codes.Code
	}{
		{"outside", dial("outside.test"), valid, codes.PermissionDenied},
		{"probe", probe, valid, codes.PermissionDenied},
		{"missing", portal, t.Context(), codes.PermissionDenied},
		{"invalid", portal, metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer invalid"), codes.Unauthenticated},
		{"client", portal, token("other-api", "target-rpc", "items.read items.write"), codes.Unauthenticated},
		{"audience", portal, token("portal-api", "other-rpc", "items.read items.write"), codes.Unauthenticated},
		{"scope", portal, token("portal-api", "target-rpc", "items.read"), codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if reply, err := tc.client.List(tc.ctx, &health.HealthListRequest{}); reply != nil || status.Code(err) != tc.want {
				t.Fatalf("lookup = %v, %v, want %s", reply, err, tc.want)
			}
		})
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("got %d handler calls, want only the authorized lookup", n)
	}
}

func TestDelegationEndToEndOverMTLS(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	var gotExchangeScope atomic.Value

	iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		rawScope := r.PostForm.Get("scope")
		gotExchangeScope.Store(rawScope)
		nowSec := iss.Clock.Load()
		tok, err := iss.SignToken(map[string]any{
			"iss": iss.URL, "aud": r.PostForm.Get("audience"),
			"client_id": "portal-api", "azp": "portal-api",
			"sub": "user-1", "sid": "sess-1", "jti": "jti-2",
			"scope": rawScope, "iat": nowSec, "exp": nowSec + 30,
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

	type validationPause struct {
		done  <-chan struct{}
		reads atomic.Int32
	}
	var pause atomic.Pointer[validationPause]
	var pauseValidation atomic.Bool
	serverTrust := iss.Trust(t, func(c *identity.Config) {
		c.RefreshInterval = 5 * time.Second
		c.MaxAge = time.Hour
		c.Timeout = time.Second
		c.Now = func() time.Time {
			if p := pause.Load(); p != nil && p.reads.Add(1) == 2 {
				<-p.done
			}
			return time.Unix(iss.Clock.Load(), 0)
		}
	})

	methods := []string{health.Health_Check_FullMethodName}
	scopes := map[string][]string{health.Health_Check_FullMethodName: {"items.read", "items.write"}}
	guard, err := delegation.NewServer(serverTrust, delegation.ServerConfig{
		Scopes:   scopes,
		Audience: "target-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "portal-api",
				Methods:  methods,
			},
			"other.test": {
				ClientID: "other-api",
				Methods:  methods,
			},
			"probe.test": {
				CheckHealth: true,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	methods[0] = "/svc/Other"
	scopes[health.Health_Check_FullMethodName][1] = "items.read"
	clear(scopes)
	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test", "other.test", "probe.test")
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()

	spans := oteltest.RecordSpans(t)
	var portalHandled atomic.Int32
	var shortReceiverBudget atomic.Bool
	srv, err := peer.NewTLSServer(service.Server{
		ListenOn: addr, TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 4000,
	}, peertest.TLSFiles(dir, "server"), guard.AllowedPeers(), func(*grpc.Server) {}, peer.WithUnaryInterceptors(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
			if shortReceiverBudget.Load() || pauseValidation.Load() {
				bounded, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
				if pauseValidation.Load() {
					pause.Store(&validationPause{done: bounded.Done()})
					defer pause.Store(nil)
				}
				return handle(bounded, req)
			}
			return handle(ctx, req)
		},
		guard.UnaryServerInterceptor(),
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handle grpc.UnaryHandler) (any, error) {
			if id, _ := peer.Identity(ctx); id == "portal.test" {
				portalHandled.Add(1)
				c, ok := delegation.Caller(ctx)
				if !ok || c.Peer != "portal.test" || c.Access.ClientID != "portal-api" || c.Access.Subject != "user-1" || !c.Access.HasScope("items.write") {
					return nil, status.Error(codes.Internal, "missing verified delegation")
				}
			}
			return handle(ctx, req)
		},
	))
	if err != nil {
		_ = l.Close()
		t.Fatal(err)
	}
	logs := oteltest.CaptureLogs(t)
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.ServeOn(t.Context(), l) }()
	t.Cleanup(func() {
		if err := <-serveDone; err != nil {
			t.Error(err)
		}
	})

	portalTrust := iss.Trust(t, func(c *identity.Config) {
		c.MaxAge = time.Hour
		c.Timeout = time.Second
	})

	ex, err := delegation.NewExchanger(t.Context(), portalTrust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Name: "target", Audience: "target-rpc",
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
	creds, err := ex.Exchange(authedCtx, "items.read", "items.write")
	if err != nil {
		t.Fatalf("exchange failed: %v", err)
	}
	if got, _ := gotExchangeScope.Load().(string); got != "items.read items.write" {
		t.Fatalf("exchange scope = %q, want %q", got, "items.read items.write")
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

	t.Run("receiver_deadline_during_claim_validation", func(t *testing.T) {
		if err := guard.Ready(t.Context()); err != nil {
			t.Fatal(err)
		}
		before := portalHandled.Load()
		pauseValidation.Store(true)
		defer pauseValidation.Store(false)
		var trailer metadata.MD
		_, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{},
			grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
		if status.Code(err) != codes.DeadlineExceeded || !peer.Uncommitted(trailer) || portalHandled.Load() != before {
			t.Fatalf("receiver deadline: err=%v, trailer=%v, handler calls=%d", err, trailer, portalHandled.Load()-before)
		}
	})

	t.Run("missing_method_scope", func(t *testing.T) {
		before := portalHandled.Load()
		for _, scope := range []string{"items.read", "items.write"} {
			partial, err := ex.Exchange(authedCtx, scope)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := portalClient.Check(t.Context(), &health.HealthCheckRequest{}, grpc.PerRPCCredentials(partial)); status.Code(err) != codes.PermissionDenied {
				t.Errorf("delegated call with only %s returned %v, want PermissionDenied", scope, err)
			}
		}
		if portalHandled.Load() != before {
			t.Fatalf("missing scope reached handler (%d calls)", portalHandled.Load()-before)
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

	t.Run("receiver_deadline_during_jwks_refresh", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		t.Cleanup(func() { iss.SetCertsHandler(nil) })
		shortReceiverBudget.Store(true)
		defer shortReceiverBudget.Store(false)
		iss.Clock.Add(5)
		release := make(chan struct{})
		before := iss.JWKSRequests.Load()
		iss.SetCertsHandler(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-release:
				_ = json.MarshalWrite(w, map[string]any{"keys": []any{iss.Key.Public}})
			}
		})
		logs.Reset()
		spans.Reset()
		var timeoutTrailer metadata.MD
		_, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&timeoutTrailer))
		close(release)
		if status.Code(err) != codes.DeadlineExceeded || !peer.Uncommitted(timeoutTrailer) {
			t.Fatalf("receiver deadline returned %v trailer=%v, want DeadlineExceeded+uncommitted", err, timeoutTrailer)
		}
		if iss.JWKSRequests.Load() != before+1 {
			t.Fatal("receiver deadline did not occur during a JWKS refresh")
		}
		if _, ok := oteltest.CollectMetrics(t, reader)["auth_source_errors_total"]; ok {
			t.Error("receiver deadline counted as an authentication source error")
		}
		if strings.Contains(logs.String(), `"msg":"delegated authentication"`) {
			t.Errorf("receiver deadline logged as an authentication source error")
		}
		for _, span := range spans.Started() {
			for _, event := range span.Events() {
				if event.Name == "delegated authentication" {
					t.Errorf("receiver deadline recorded as an authentication source event: %v", event)
				}
			}
		}
		if _, err := serverTrust.DelegatedAccess(t.Context(), unknownKeyRaw, identity.DelegatedProfile{
			DelegatorClientID: "portal-api", Audience: "target-rpc",
		}); !errors.Is(err, identity.ErrInvalid) {
			t.Fatalf("shared refresh did not complete successfully: %v", err)
		}
	})

	t.Run("receiver_jwks_source_timeout", func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		t.Cleanup(func() { iss.SetCertsHandler(nil) })
		iss.Clock.Add(5)
		iss.SetCertsHandler(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		logs.Reset()
		spans.Reset()
		var trailer metadata.MD
		if _, err := portalClient.Check(unknownCtx, &health.HealthCheckRequest{}, grpc.Trailer(&trailer)); status.Code(err) != codes.DeadlineExceeded || !peer.Uncommitted(trailer) {
			t.Fatalf("receiver JWKS source timeout returned %v trailer=%v, want DeadlineExceeded+uncommitted", err, trailer)
		}
		if err := serverTrust.Ready(t.Context()); err != nil {
			t.Fatalf("warm keys unavailable after refresh timeout: %v", err)
		}
		points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "auth_source_errors_total")
		if len(points) != 1 || points[0].Value != 1 {
			t.Fatal("expected one authentication source error")
		}
		if got, ok := points[0].Attributes.Value("access.reason"); !ok || got.AsString() != "source_timeout" {
			t.Errorf("expected access.reason source_timeout, got %v", got)
		}
		checkSourceFailure(t, "source_timeout")
	})
}
