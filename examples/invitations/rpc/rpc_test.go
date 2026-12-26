package invitationsrpc_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	invitationsrpc "example.com/backend/examples/invitations/rpc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/delegation/unary"
	identity "example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

type invitationOwner struct {
	invitationsv1.UnimplementedInvitationsServiceServer
	key, createdID, invalidEmailID, timeoutID, missingID string
}

func (s invitationOwner) CreateInvitation(ctx context.Context, req *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	if req.GetIdempotencyKey() != s.key {
		return nil, status.Error(codes.InvalidArgument, "unexpected key")
	}
	switch req.GetEmail() {
	case "alex@example.test":
		return &invitationsv1.CreateInvitationResponse{Id: new(s.createdID)}, nil
	case "invalid-id@example.test":
		return &invitationsv1.CreateInvitationResponse{Id: new("not-a-uuid")}, nil
	case "busy@example.test":
		peer.MarkUncommitted(ctx)
		return nil, status.Error(codes.ResourceExhausted, "busy")
	default:
		return nil, status.Error(codes.Unavailable, "unavailable")
	}
}

func (s invitationOwner) GetInvitation(_ context.Context, req *invitationsv1.GetInvitationRequest) (*invitationsv1.GetInvitationResponse, error) {
	switch req.GetId() {
	case s.invalidEmailID:
		return &invitationsv1.GetInvitationResponse{Id: req.Id, Email: new("not-an-email")}, nil
	case s.timeoutID:
		return nil, status.Error(codes.DeadlineExceeded, "timeout")
	case s.missingID:
		return nil, status.Error(codes.NotFound, "not found")
	default:
		return &invitationsv1.GetInvitationResponse{Id: new(s.createdID), Email: new("alex@example.test")}, nil
	}
}

func TestHandlerAndPortalValidation(t *testing.T) {
	rpcCutoff := svc.WriteReserve.Milliseconds()
	rpcTimeoutError := fmt.Sprintf("invitations RPC TimeoutMillis must exceed %d ms", rpcCutoff)
	t.Run("handler_and_server_guards", func(t *testing.T) {
		if _, err := invitationsrpc.NewHandler("", svc.Invitations{}); err == nil {
			t.Fatal("accepted empty team ID")
		}
		if _, err := invitationsrpc.NewHandler(uuid.New().String(), svc.Invitations{}); err == nil {
			t.Fatal("accepted nil database pool")
		}
		cfg := invitationsrpc.ServerConfig{
			Server: service.Server{ListenOn: "127.0.0.1:8443", MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
			TeamID: uuid.New().String(),
		}
		for _, timeout := range []int64{rpcCutoff - 1, rpcCutoff} {
			cfg.Server.TimeoutMillis = timeout
			if srv, err := invitationsrpc.NewServer(t.Context(), cfg, nil, nil); err == nil || err.Error() != rpcTimeoutError || srv != nil {
				t.Errorf("server timeout %d ms = %v, want %q and nil server", timeout, err, rpcTimeoutError)
			}
		}
		cfg.Server.TimeoutMillis = rpcCutoff + 1
		if _, err := invitationsrpc.NewServer(t.Context(), cfg, nil, nil); err == nil || err.Error() != "invitations RPC requires a canonical team ID and database" {
			t.Fatalf("server timeout %d ms = %v, want handler validation to reject missing database", cfg.Server.TimeoutMillis, err)
		}
		var nilHandler *invitationsrpc.Handler
		if _, err := nilHandler.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatalf("nil handler create = %v, want Unavailable", err)
		}
		if _, err := nilHandler.GetInvitation(t.Context(), &invitationsv1.GetInvitationRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatalf("nil handler get = %v, want Unavailable", err)
		}
		var zeroHandler invitationsrpc.Handler
		if _, err := zeroHandler.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatalf("zero handler create = %v, want Unavailable", err)
		}
		if _, err := zeroHandler.GetInvitation(t.Context(), &invitationsv1.GetInvitationRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatalf("zero handler get = %v, want Unavailable", err)
		}
	})

	iss := bearertest.NewIssuer(t)
	var exchangeScope atomic.Value
	exchangeScope.Store("")
	iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		scope := r.PostForm.Get("scope")
		exchangeScope.Store(scope)
		nowSec := iss.Clock.Load()
		tok, err := iss.SignToken(map[string]any{
			"iss": iss.URL, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
			"sub": "admin", "sid": "s1", "jti": uuid.New().String(),
			"scope": scope, "iat": nowSec, "exp": nowSec + 30,
		})
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_ = json.MarshalWrite(w, map[string]any{
			"access_token":      tok,
			"token_type":        "Bearer",
			"issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
		})
	})
	trust := iss.Trust(t)

	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	tlsFiles := peertest.TLSFiles(dir, "server")
	creds, err := tlsFiles.ServerCredentials([]string{"portal.test"})
	if err != nil {
		t.Fatal(err)
	}
	owner := invitationOwner{
		key: uuid.New().String(), createdID: uuid.New().String(), invalidEmailID: uuid.New().String(),
		timeoutID: uuid.New().String(), missingID: uuid.New().String(),
	}
	addr := peertest.StartServer(t, func(s *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(s, owner)
	}, grpc.Creds(creds))

	portal := invitationsrpc.PortalConfig{
		Server:  service.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:     web.TLS{CertFile: tlsFiles.CertFile, KeyFile: tlsFiles.KeyFile},
		Profile: identity.Profile{ClientID: "frontend-web", Audience: "portal-api"},
	}
	dest := unary.Destination{
		Name: "invitations", ServerName: "server.test", TLS: peertest.TLSFiles(dir, "portal.test"),
		Caller: rpcclient.Caller{ListenOn: portal.Server.ListenOn, TimeoutMillis: portal.Server.TimeoutMillis, MaxBytes: portal.Server.MaxBytes},
		Peer:   rpcclient.Target{Target: addr, TimeoutMillis: rpcCutoff + 1},
	}
	t.Run("portal_rpc_timeout", func(t *testing.T) {
		for _, timeout := range []int64{rpcCutoff - 1, rpcCutoff} {
			short := dest
			short.Peer.TimeoutMillis = timeout
			target, conn, err := invitationsrpc.OpenTarget(nil, short)
			if conn != nil {
				_ = conn.Close()
			}
			if err == nil || err.Error() != rpcTimeoutError || conn != nil || target != nil {
				t.Errorf("portal RPC timeout %d ms = %v, want %q and nil handles", timeout, err, rpcTimeoutError)
			}
		}
	})
	target, conn, err := invitationsrpc.OpenTarget(ex, dest)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	t.Run("portal_startup", func(t *testing.T) {
		cfg := portal
		httpCutoff := (svc.WriteReserve + budget.CallerReserve).Milliseconds()
		cfg.Server.TimeoutMillis = httpCutoff
		if _, err := invitationsrpc.MountPortal(t.Context(), cfg, trust, new(unary.Target[invitationsv1.InvitationsServiceClient])); err == nil || err.Error() != "invitations portal requires a delegated RPC target" {
			t.Fatalf("mount with unbound target and short timeout = %v, want target rejection", err)
		}
		want := fmt.Sprintf("invitations portal TimeoutMillis must exceed %d ms", httpCutoff)
		if srv, err := invitationsrpc.MountPortal(t.Context(), cfg, trust, target); err == nil || err.Error() != want || srv != nil {
			t.Fatalf("portal timeout %d ms = %v, want %q and nil server", cfg.Server.TimeoutMillis, err, want)
		}
		cfg.Server.TimeoutMillis++
		if _, err := invitationsrpc.MountPortal(t.Context(), cfg, trust, target); err != nil {
			t.Fatal(err)
		}
	})
	srv, err := invitationsrpc.MountPortal(t.Context(), portal, trust, target)
	if err != nil {
		t.Fatal(err)
	}

	nowSec := iss.Clock.Load()
	fullTok := iss.Sign(t, map[string]any{
		"iss": iss.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "admin", "sid": "s1", "jti": uuid.New().String(),
		"scope": "invitations.get invitations.create", "iat": nowSec - 5, "exp": nowSec + 120,
	})
	readTok := iss.Sign(t, map[string]any{
		"iss": iss.URL, "aud": "portal-api", "client_id": "frontend-web", "azp": "frontend-web",
		"sub": "admin", "sid": "s1", "jti": uuid.New().String(),
		"scope": "invitations.get", "iat": nowSec - 5, "exp": nowSec + 120,
	})

	call := func(t *testing.T, tok, key, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/invitations", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}
	assertProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != wantHTTP || p.Code != wantCode || len(w.Header().Values("Location")) != 0 {
			t.Fatalf("got %d %s, want %d %s", w.Code, p.Code, wantHTTP, wantCode)
		}
	}

	key := `"` + owner.key + `"`
	createdID := owner.createdID

	t.Run("portal_request_validation", func(t *testing.T) {
		badBody := strings.NewReader("{")
		badReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/invitations", badBody)
		badReq.Header.Set("Authorization", "Bearer "+readTok)
		badReq.Header.Set("Content-Type", "application/json")
		badReq.Header.Set("Idempotency-Key", "bad")
		badW := httptest.NewRecorder()
		srv.ServeHTTP(badW, badReq)
		if badW.Code != http.StatusForbidden || badBody.Len() != 1 || badW.Header().Get("Connection") != "close" {
			t.Fatalf("read-only scope with bad key/body: HTTP %d unread=%d conn=%q", badW.Code, badBody.Len(), badW.Header().Get("Connection"))
		}
		if got := exchangeScope.Load(); got != "" {
			t.Fatalf("read-only caller contacted token exchange with scope %q", got)
		}
		if w := call(t, fullTok, "bad", `{"email":"alex@example.test"}`); w.Code != http.StatusBadRequest {
			t.Fatalf("bad key HTTP %d, want 400", w.Code)
		}
		for _, body := range []string{`{}`, `{"email":null}`, `{"email":""}`, `{"email":"not-an-email"}`, `{"email":"Alice <alex@example.test>"}`} {
			if w := call(t, fullTok, key, body); w.Code != http.StatusBadRequest {
				t.Fatalf("body %s HTTP %d, want 400", body, w.Code)
			}
		}
		for name, path := range map[string]string{
			"bad_id": "/v1/invitations/not-a-uuid",
			"query":  "/v1/invitations/" + createdID + "?x=1",
			"key":    "/v1/invitations/" + createdID,
		} {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
			r.Header.Set("Authorization", "Bearer "+readTok)
			if name == "key" {
				r.Header.Set("Idempotency-Key", key)
			}
			gw := httptest.NewRecorder()
			srv.ServeHTTP(gw, r)
			if gw.Code != http.StatusBadRequest {
				t.Fatalf("GET %s HTTP %d, want 400", name, gw.Code)
			}
		}
		if iss.TokenRequests.Load() != 0 {
			t.Fatal("invalid request reached the token exchange")
		}
	})

	t.Run("portal_create_and_get_roundtrip", func(t *testing.T) {
		w := call(t, fullTok, key, `{"email":"alex@example.test"}`)
		var created struct {
			ID string `json:"id"`
		}
		if w.Code != http.StatusCreated || w.Header().Get("Location") != "/v1/invitations/"+createdID ||
			json.Unmarshal(w.Body.Bytes(), &created) != nil || created.ID != createdID {
			t.Fatalf("invalid create response, HTTP %d", w.Code)
		}
		if got := exchangeScope.Swap(""); got != "invitations.create invitations.get" {
			t.Fatalf("create exchange scope = %q, want invitations.create invitations.get", got)
		}
		for _, tok := range []string{fullTok, readTok} {
			getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, w.Header().Get("Location"), http.NoBody)
			getReq.Header.Set("Authorization", "Bearer "+tok)
			getW := httptest.NewRecorder()
			srv.ServeHTTP(getW, getReq)
			var got struct {
				ID    string `json:"id"`
				Email string `json:"email"`
			}
			if getW.Code != http.StatusOK || getW.Header().Get("Cache-Control") != "no-store" ||
				json.Unmarshal(getW.Body.Bytes(), &got) != nil || got.ID != createdID || got.Email != "alex@example.test" {
				t.Fatalf("invalid GET Location response, HTTP %d", getW.Code)
			}
			if got := exchangeScope.Swap(""); got != "invitations.get" {
				t.Fatalf("get exchange scope = %q, want invitations.get", got)
			}
		}
	})

	t.Run("portal_downstream_problems", func(t *testing.T) {
		get := func(id string) *httptest.ResponseRecorder {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/invitations/"+id, http.NoBody)
			r.Header.Set("Authorization", "Bearer "+readTok)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			return w
		}
		assertProblem(t, get(uuid.New().String()), http.StatusBadGateway, "invalid_reply")
		assertProblem(t, get(owner.invalidEmailID), http.StatusBadGateway, "invalid_reply")
		assertProblem(t, get(owner.timeoutID), http.StatusGatewayTimeout, "timeout")
		assertProblem(t, get(owner.missingID), http.StatusNotFound, "not_found")
		assertProblem(t, call(t, fullTok, key, `{"email":"invalid-id@example.test"}`), http.StatusBadGateway, "invalid_reply")
		assertProblem(t, call(t, fullTok, key, `{"email":"busy@example.test"}`), http.StatusServiceUnavailable, "dependency_unavailable")
		assertProblem(t, call(t, fullTok, key, `{"email":"unknown@example.test"}`), http.StatusInternalServerError, "outcome_unknown")
	})
}
