package portal_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	bookingportal "example.com/backend/examples/booking/rpc/portal"
	"example.com/backend/internal/platform/bearerhttp"
	"example.com/backend/internal/platform/delegation"
	delegatedportal "example.com/backend/internal/platform/delegation/portal"
	"example.com/backend/internal/platform/delegation/unary"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
)

type stubBookingClient struct {
	createFn func(context.Context, *bookingv1.CreateReservationRequest, ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error)
	getFn    func(context.Context, *bookingv1.GetReservationRequest, ...grpc.CallOption) (*bookingv1.GetReservationResponse, error)
}

func (s stubBookingClient) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
	return s.createFn(ctx, req, opts...)
}

func (s stubBookingClient) GetReservation(ctx context.Context, req *bookingv1.GetReservationRequest, opts ...grpc.CallOption) (*bookingv1.GetReservationResponse, error) {
	return s.getFn(ctx, req, opts...)
}

func TestBookingPortalValidation(t *testing.T) {
	iss := bearertest.NewIssuer(t)
	defaultTokenHandler := func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		nowSec := iss.Clock.Load()
		tok, err := iss.SignToken(map[string]any{
			"iss": iss.URL, "aud": "booking-rpc", "client_id": "booking-portal", "azp": "booking-portal",
			"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
			"scope": r.PostForm.Get("scope"), "iat": nowSec, "exp": nowSec + 30,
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
	}
	iss.SetTokenHandler(defaultTokenHandler)
	trust := iss.Trust(t)

	ex, err := delegation.NewExchanger(t.Context(), trust, delegation.ExchangerConfig{
		ClientID: "booking-portal", ClientSecret: "portal-secret", Timeout: time.Second, MaxBytes: 8192,
		Name: "booking", Audience: "booking-rpc",
	})
	if err != nil {
		t.Fatal(err)
	}

	dir := peertest.WriteStandardPKI(t, time.Now(), "portal.test")
	tlsFiles := peertest.TLSFiles(dir, "server")
	serverTLS := web.TLS{CertFile: tlsFiles.CertFile, KeyFile: tlsFiles.KeyFile}
	profile := bookingportal.Profile()
	cfg := bearerhttp.Config{
		Server:  service.Server{ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000},
		TLS:     serverTLS,
		Profile: identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
	}
	endpoint := delegatedportal.Endpoint{
		Name: "booking", ServerName: "server.test", TLS: peertest.TLSFiles(dir, "portal.test"),
		Peer: rpcclient.Target{Target: "127.0.0.1:8445", TimeoutMillis: 601},
	}
	dest := unary.Destination{
		ServerName: endpoint.ServerName, TLS: endpoint.TLS, Peer: endpoint.Peer,
		Caller: rpcclient.Caller{ListenOn: cfg.Server.ListenOn, TimeoutMillis: cfg.Server.TimeoutMillis, MaxBytes: cfg.Server.MaxBytes},
	}
	var (
		rpcErr     error
		rpcReply   *bookingv1.CreateReservationResponse
		getErr     error
		getReply   *bookingv1.GetReservationResponse
		rpcTrailer metadata.MD
	)
	resetRPC := func() {
		rpcErr, rpcReply, getErr, getReply, rpcTrailer = nil, nil, nil, nil, nil
	}
	var rpcCalls int
	client := stubBookingClient{
		createFn: func(_ context.Context, _ *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
			rpcCalls++
			for _, opt := range opts {
				if trailer, ok := opt.(grpc.TrailerCallOption); ok {
					*trailer.TrailerAddr = rpcTrailer
				}
			}
			return rpcReply, rpcErr
		},
		getFn: func(context.Context, *bookingv1.GetReservationRequest, ...grpc.CallOption) (*bookingv1.GetReservationResponse, error) {
			rpcCalls++
			return getReply, getErr
		},
	}
	target, conn, err := unary.Open(ex, dest, func(grpc.ClientConnInterface) bookingv1.BookingServiceClient { return client })
	if err != nil {
		t.Fatalf("portal rejected an RPC budget above the write reserve: %v", err)
	}
	defer conn.Close()
	for _, tc := range []struct{ incoming, rpc int64 }{{650, 601}, {2000, 600}, {1000, 951}} {
		invalid, peer := cfg, endpoint
		invalid.Server.TimeoutMillis = tc.incoming
		peer.Peer.TimeoutMillis = tc.rpc
		err := profile.Run(t.Context(), invalid, delegatedportal.ExchangeConfig{}, peer)
		if detail, ok := configerr.Details(err); !ok || detail.Field != "TimeoutMillis" {
			t.Fatalf("invalid timeout %+v gave %v", tc, err)
		}
	}
	boundary := cfg
	boundary.Server.TimeoutMillis = 651
	if err := profile.Run(t.Context(), boundary, delegatedportal.ExchangeConfig{}, endpoint); !errors.Is(err, identity.ErrConfig) {
		t.Fatalf("valid timeouts rejected before checking credentials: %v", err)
	}
	secret := filepath.Join(t.TempDir(), "private-path")
	if err := os.WriteFile(secret, []byte("private-secret\nsecond"), 0o600); err != nil {
		t.Fatal(err)
	}
	failure := profile.Run(t.Context(), boundary, delegatedportal.ExchangeConfig{ClientSecretFile: secret}, endpoint)
	if detail, ok := configerr.Details(failure); !ok || detail.Field != "ClientSecretFile" || detail.Reason != string(configerr.Invalid) || strings.Contains(failure.Error(), "private-") {
		t.Fatalf("invalid secret or unredacted diagnostic: %v", failure)
	}
	auth, err := identity.BearerForRoutes(trust, cfg.Profile)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	register, policies := profile.Routes(target, cfg.Server.MaxBytes)
	web.MustProtect(mux, register, policies)
	prepared, err := web.PrepareTLS(cfg.TLS)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := web.NewWithAuth(t.Context(), cfg.Server, mux, auth, func(ctx context.Context) bool { return trust.Ready(ctx) == nil }, prepared)
	if err != nil {
		t.Fatal(err)
	}

	nowSec := iss.Clock.Load()
	fullTok := iss.Sign(t, map[string]any{
		"iss": iss.URL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
		"scope": "booking.read booking.write", "iat": nowSec - 5, "exp": nowSec + 120,
	})
	readTok := iss.Sign(t, map[string]any{
		"iss": iss.URL, "aud": "booking-portal", "client_id": "booking-web", "azp": "booking-web",
		"sub": "employee", "sid": "s1", "jti": uuid.New().String(),
		"scope": "booking.read", "iat": nowSec - 5, "exp": nowSec + 120,
	})

	call := func(t *testing.T, tok, key, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+tok)
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		return w
	}

	key := `"` + uuid.New().String() + `"`
	for _, suffix := range []string{"?", "?invalid=1"} {
		body := strings.NewReader("{")
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations"+suffix, body)
		req.Header.Set("Authorization", "Bearer "+fullTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		result := httptest.NewRecorder()
		srv.ServeHTTP(result, req)
		if result.Code != 400 || body.Len() != 1 {
			t.Fatalf("unexpected query %q: HTTP %d unread %d", suffix, result.Code, body.Len())
		}
	}
	for path, want := range map[string]int{"/v1/reservations": 405, "/v1/reservations/count": 400, "/v1/reservations/30000000-0000-4000-8000-000000000001?": 400} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody)
		req.Header.Set("Authorization", "Bearer "+fullTok)
		result := httptest.NewRecorder()
		srv.ServeHTTP(result, req)
		if result.Code != want {
			t.Fatalf("unexpected GET %s: HTTP %d", path, result.Code)
		}
	}

	badBody := strings.NewReader("{")
	badReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", badBody)
	badReq.Header.Set("Authorization", "Bearer "+readTok)
	badReq.Header.Set("Content-Type", "application/json")
	badReq.Header.Set("Idempotency-Key", "bad")
	badW := httptest.NewRecorder()
	srv.ServeHTTP(badW, badReq)
	if badW.Code != http.StatusForbidden || badBody.Len() != 1 || badW.Header().Get("Connection") != "close" {
		t.Fatalf("read-only scope with bad key/body: HTTP %d unread=%d conn=%q", badW.Code, badBody.Len(), badW.Header().Get("Connection"))
	}
	if w := call(t, fullTok, "bad", `{"room":"R1"}`); w.Code != http.StatusBadRequest {
		t.Fatalf("bad key HTTP %d, want 400", w.Code)
	}
	if iss.TokenRequests.Load() != 0 || rpcCalls != 0 {
		t.Fatal("rejected input reached token exchange or RPC")
	}

	createdID := uuid.New().String()
	rpcReply, rpcErr = &bookingv1.CreateReservationResponse{Id: new(createdID)}, nil
	w := call(t, fullTok, key, `{"room":"R1"}`)
	resetRPC()
	if w.Code != http.StatusCreated || w.Header().Get("Location") != "/v1/reservations/"+createdID {
		t.Fatalf("created HTTP %d loc=%q", w.Code, w.Header().Get("Location"))
	}
	getReply, getErr = &bookingv1.GetReservationResponse{Id: new(createdID), Room: new("R1")}, nil
	for _, tok := range []string{fullTok, readTok} {
		getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, w.Header().Get("Location"), http.NoBody)
		getReq.Header.Set("Authorization", "Bearer "+tok)
		getW := httptest.NewRecorder()
		srv.ServeHTTP(getW, getReq)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if getW.Code != http.StatusOK || getW.Header().Get("Cache-Control") != "no-store" ||
			json.Unmarshal(getW.Body.Bytes(), &got) != nil || got.ID != createdID || got.Room != "R1" {
			t.Fatalf("GET Location HTTP %d body=%s", getW.Code, getW.Body.String())
		}
	}
	resetRPC()
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != wantHTTP || p.Code != wantCode || len(w.Header().Values("Location")) != 0 {
			t.Fatalf("got HTTP %d problem=%+v Location=%q, want %d %s without Location", w.Code, p, w.Header().Get("Location"), wantHTTP, wantCode)
		}
	}

	for _, tc := range []struct {
		name     string
		reply    *bookingv1.GetReservationResponse
		err      error
		wantHTTP int
		wantCode string
	}{
		{"empty_room", &bookingv1.GetReservationResponse{Id: new(createdID), Room: new("")}, nil, http.StatusBadGateway, "invalid_reply"},
		{"wrong_id", &bookingv1.GetReservationResponse{Id: new(uuid.New().String()), Room: new("R1")}, nil, http.StatusBadGateway, "invalid_reply"},
		{"not_found", nil, status.Error(codes.NotFound, "NotFound"), http.StatusNotFound, "not_found"},
	} {
		t.Run("get/"+tc.name, func(t *testing.T) {
			t.Cleanup(resetRPC)
			getReply, getErr, rpcTrailer = tc.reply, tc.err, nil
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+createdID, http.NoBody)
			r.Header.Set("Authorization", "Bearer "+readTok)
			gw := httptest.NewRecorder()
			srv.ServeHTTP(gw, r)
			checkProblem(t, gw, tc.wantHTTP, tc.wantCode)
		})
	}

	for _, tc := range []struct {
		name     string
		reply    *bookingv1.CreateReservationResponse
		err      error
		trailer  metadata.MD
		wantHTTP int
		wantCode string
	}{
		{"invalid_id", &bookingv1.CreateReservationResponse{Id: new("not-a-uuid")}, nil, nil, http.StatusInternalServerError, "outcome_unknown"},
		{"mismatch", nil, status.Error(codes.FailedPrecondition, "mismatch"), nil, http.StatusUnprocessableEntity, "idempotency_payload_mismatch"},
		{"occupied", nil, status.Error(codes.AlreadyExists, "AlreadyExists"), nil, http.StatusConflict, "conflict"},
		{"unavailable_uncommitted", nil, status.Error(codes.Unavailable, "Unavailable"), metadata.Pairs("write-outcome", "uncommitted"), http.StatusServiceUnavailable, "dependency_unavailable"},
		{"unavailable_without_trailer", nil, status.Error(codes.Unavailable, "Unavailable"), nil, http.StatusInternalServerError, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(resetRPC)
			rpcReply, rpcErr, rpcTrailer = tc.reply, tc.err, tc.trailer
			checkProblem(t, call(t, fullTok, key, `{"room":"R1"}`), tc.wantHTTP, tc.wantCode)
		})
	}

	for _, tc := range []struct {
		name      string
		idpStatus int
		idpBody   string
		wantHTTP  int
		wantCode  string
	}{
		{"unavailable", http.StatusServiceUnavailable, `{"error":"temporarily_unavailable"}`, http.StatusServiceUnavailable, "dependency_unavailable"},
		{"denied", http.StatusBadRequest, `{"error":"access_denied"}`, http.StatusForbidden, "forbidden"},
		{"invalid_reply", http.StatusOK, `{"access_token":"not-a-jwt","token_type":"Bearer","issued_token_type":"urn:ietf:params:oauth:token-type:access_token"}`, http.StatusBadGateway, "invalid_reply"},
	} {
		t.Run("exchange/"+tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				iss.SetTokenHandler(defaultTokenHandler)
				resetRPC()
			})
			iss.SetTokenHandler(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.idpStatus)
				_, _ = w.Write([]byte(tc.idpBody))
			})
			beforeCalls := rpcCalls
			checkProblem(t, call(t, fullTok, key, `{"room":"R1"}`), tc.wantHTTP, tc.wantCode)
			getReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+createdID, http.NoBody)
			getReq.Header.Set("Authorization", "Bearer "+readTok)
			gw := httptest.NewRecorder()
			srv.ServeHTTP(gw, getReq)
			checkProblem(t, gw, tc.wantHTTP, tc.wantCode)
			if rpcCalls != beforeCalls {
				t.Fatalf("failed token exchange still invoked RPC %d times", rpcCalls-beforeCalls)
			}
		})
	}
}
