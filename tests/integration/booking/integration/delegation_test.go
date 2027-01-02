//go:build integration

package booking_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegation"
	delegatedportal "example.com/backend/internal/platform/rpc/delegation/portal"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerhttp"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/booking/internal/api"
	"example.com/backend/tests/integration/booking/internal/svc"
	bookingrpc "example.com/backend/tests/integration/booking/rpc"
	"example.com/backend/tests/integration/booking/rpc/gen/bookingv1"
	bookingportal "example.com/backend/tests/integration/booking/rpc/portal"
)

const (
	bookingPortalSecret = "booking-portal-secret-canary"
	bookingRPCTimeout   = 2 * time.Second
)

type bookingDelegationEnv struct {
	owner         *pgxpool.Pool
	provider      *identitytest.Provider
	role          string
	dir           string
	rpcAddr       string
	portalAddr    string
	rpcProc       *probe.Process
	portalProc    *probe.Process
	httpsClient   *http.Client
	empToken      string
	managerToken  string
	readOnlyToken string
	visitorToken  string
	inactiveToken string
	resID         string
}

func bookingFreeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func loadBookingTrust(t *testing.T, issuerURL, caFile string) *identity.Trust {
	t.Helper()
	roots, err := tlsroots.LoadFile(caFile)
	check(t, err)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: 100 * time.Millisecond, MaxAge: 500 * time.Millisecond,
		Timeout: time.Second, MaxBytes: 64 << 10,
	})
	check(t, err)
	return trust
}

func waitBookingReady(t *testing.T, client *http.Client, addr string, rpc, portal *probe.Process) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("not ready")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		for _, child := range []*probe.Process{rpc, portal} {
			if child != nil {
				if _, exited := child.ExitCode(); exited {
					return struct{}{}, backoff.Permanent(errors.New("booking child exited during startup"))
				}
			}
		}
		req, err := http.NewRequestWithContext(waitCtx, http.MethodGet, "https://"+addr+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("booking portal %s did not become ready: %v", addr, err)
	}
}

func releaseBookingRPC(pool *pgxpool.Pool, trust *identity.Trust, runErr error) {
	if proc.CanReleaseDependencies(runErr, peer.ErrDrainTimeout) {
		trust.Close()
		pool.Close()
	}
}

func serveBookingRPCChild(t *testing.T) {
	t.Helper()
	slog.SetDefault(correlation.NewLogger(os.Stdout))
	dir := os.Getenv("TEST_BKG_DIR")
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_BKG_DSN"))
	check(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("TEST_BKG_SCHEMA")
	cfg.ConnConfig.RuntimeParams["role"] = os.Getenv("TEST_BKG_DB_ROLE")
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	var trust *identity.Trust
	var runErr error
	defer func() { releaseBookingRPC(pool, trust, runErr) }()

	trust = loadBookingTrust(t, os.Getenv("TEST_BKG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	run, runErr := bookingrpc.NewIntegrationServer(ctx, bookingRPCConfig(dir, os.Getenv("TEST_BKG_LISTEN")), trust, pool)
	check(t, runErr)
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runErr = run(runCtx)
	check(t, runErr)
}

func bookingRPCConfig(dir, listen string) bookingrpc.ServerConfig {
	return bookingrpc.ServerConfig{
		Server: service.Server{
			ListenOn: listen, TimeoutMillis: 2500,
			MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		},
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Audience: "booking-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID:    "booking-portal",
				CheckHealth: true,
				Methods: []string{
					bookingv1.BookingService_CreateReservation_FullMethodName,
					bookingv1.BookingService_GetReservation_FullMethodName,
				},
			},
			"probe.test": {
				CheckHealth: true,
			},
		},
	}
}

func serveBookingPortalChild(t *testing.T) {
	t.Helper()
	slog.SetDefault(correlation.NewLogger(os.Stdout))
	server := newBookingPortal(t, os.Getenv("TEST_BKG_DIR"), os.Getenv("TEST_BKG_ISSUER"),
		os.Getenv("TEST_BKG_LISTEN"), os.Getenv("TEST_BKG_TARGET"), nil)
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check(t, server(runCtx))
}

func newBookingPortal(t *testing.T, dir, issuer, listen, target string, observed *observedBookingClient) func(context.Context) error {
	t.Helper()
	srvCfg := service.Server{
		ListenOn: listen, TimeoutMillis: 3000,
		MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 6000,
	}
	exchange := delegatedportal.ExchangeConfig{
		ClientID: "booking-portal", ClientSecretFile: filepath.Join(dir, "exchange.secret"), Timeout: 800 * time.Millisecond, MaxBytes: 64 << 10,
	}
	newClient := bookingv1.NewBookingServiceClient
	if observed != nil {
		newClient = func(conn grpc.ClientConnInterface) bookingv1.BookingServiceClient {
			observed.BookingServiceClient = bookingv1.NewBookingServiceClient(conn)
			return observed
		}
	}
	endpoint := delegatedportal.Endpoint{
		Name: "booking", Audience: "booking-rpc", ServerName: "server.test",
		Peer: rpcclient.Target{Target: target, TimeoutMillis: bookingRPCTimeout.Milliseconds()},
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "portal.test.pem"),
			KeyFile:  filepath.Join(dir, "portal.test.key"),
		},
	}
	cfg := bearerhttp.Config{
		Server:   srvCfg,
		TLS:      web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Identity: identity.BearerConfig{TrustSource: identity.TrustSource{Issuer: issuer, CAFile: filepath.Join(dir, "oidc-ca.pem")}, Profile: identity.Profile{ClientID: "booking-web", Audience: "booking-portal"}},
	}
	profile := bookingportal.Profile()
	profile.NewClient = newClient
	return func(ctx context.Context) error { return profile.Run(ctx, cfg, exchange, endpoint) }
}

type observedBookingClient struct {
	bookingv1.BookingServiceClient
	key         string
	mu          sync.Mutex
	calls       int
	code        codes.Code
	uncommitted bool
}

func (c *observedBookingClient) CreateReservation(ctx context.Context, req *bookingv1.CreateReservationRequest, opts ...grpc.CallOption) (*bookingv1.CreateReservationResponse, error) {
	reply, err := c.BookingServiceClient.CreateReservation(ctx, req, opts...)
	if req.GetRequestKey() == c.key {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.calls++
		c.code = status.Code(err)
		for _, opt := range opts {
			if trailer, ok := opt.(grpc.TrailerCallOption); ok {
				c.uncommitted = peer.Uncommitted(*trailer.TrailerAddr)
			}
		}
	}
	return reply, err
}

func (c *observedBookingClient) checkTimeout(t *testing.T, uncommitted bool) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.calls != 1 || c.code != codes.DeadlineExceeded || c.uncommitted != uncommitted {
		t.Fatalf("portal observed %d creates, %s, uncommitted=%t, want one DeadlineExceeded, uncommitted=%t", c.calls, c.code, c.uncommitted, uncommitted)
	}
}

func serveBookingTest(t *testing.T, serve func(context.Context) error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- serve(t.Context()) }()
	t.Cleanup(func() { check(t, <-done) })
}

func (e *bookingDelegationEnv) anotherPortal(t *testing.T, observed *observedBookingClient) *bookingDelegationEnv {
	t.Helper()
	replica := *e
	replica.portalAddr = bookingFreeAddr(t)
	server := newBookingPortal(t, e.dir, e.provider.Issuer, replica.portalAddr, e.rpcAddr, observed)
	serveBookingTest(t, server)
	waitBookingReady(t, e.httpsClient, replica.portalAddr, e.rpcProc, nil)
	return &replica
}

func (e *bookingDelegationEnv) startObservedRPC(t *testing.T, observe grpc.UnaryServerInterceptor) {
	t.Helper()
	cfg := e.owner.Config()
	cfg.ConnConfig.RuntimeParams["role"] = e.role
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	check(t, err)
	var trust *identity.Trust
	var runErr error
	t.Cleanup(func() { releaseBookingRPC(pool, trust, runErr) })
	reservations, err := svc.NewReservations(nil, pool, nil)
	check(t, err)
	check(t, reservations.CheckSchema(t.Context()))
	handler := bookingrpc.NewIntegrationHandler(reservations)

	trust = loadBookingTrust(t, e.provider.Issuer, filepath.Join(e.dir, "oidc-ca.pem"))
	e.rpcAddr, e.rpcProc = bookingFreeAddr(t), nil
	c := bookingRPCConfig(e.dir, e.rpcAddr)
	guard, err := delegation.NewServer(trust, c.Delegation())
	check(t, err)
	server, err := guard.NewTLSServer(c.Server, c.TLS, func(g *grpc.Server) {
		bookingv1.RegisterBookingServiceServer(g, handler)
	}, peer.WithUnaryInterceptors(observe), peer.WithReadiness(func(ctx context.Context) bool {
		return reservations.CheckAccess(ctx) == nil
	}))
	check(t, err)
	serveBookingTest(t, func(ctx context.Context) error {
		runErr = server.Serve(ctx)
		return runErr
	})
}

func newBookingDelegationEnv(t *testing.T) *bookingDelegationEnv {
	t.Helper()
	dsn := setupDatabase(t)
	ctx := t.Context()
	owner := pgtest.Pool(t, dsn)
	pgtest.Apply(t, owner, "tests/integration/booking/schema/migrations/00001_booking.sql")

	provider := identitytest.New(t, "booking-web", "booking-portal", "booking.read booking.write")
	provider.EnableTokenExchange("booking-portal", bookingPortalSecret, 90*time.Second, "booking-rpc")

	_, err := owner.Exec(ctx, `WITH people AS (
		INSERT INTO customers (issuer, subject)
		SELECT $1, name FROM unnest('{employee,manager,visitor,inactive}'::text[]) name
		RETURNING account_id, subject
	) INSERT INTO office_staff (customer_id, office, rooms, manages)
		SELECT account_id, office, rooms, manages FROM people JOIN (VALUES
			('employee', 'west', '{R1,R2}'::text[], '{}'::text[]),
			('manager', 'west', '{R2}', '{R1}'),
			('visitor', 'east', '{R3}', '{R1}')
		) grants(subject, office, rooms, manages) USING (subject)`, provider.Issuer)
	check(t, err)

	schema := owner.Config().ConnConfig.RuntimeParams["search_path"]
	role := "booking_rpc_" + schema
	_, err = owner.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT ON customers, office_staff, reservations TO "+role+
		"; GRANT UPDATE(lock_anchor) ON office_staff TO "+role+
		"; GRANT INSERT ON reservations TO "+role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, err := owner.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		check(t, err)
	})

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test"))
	check(t, os.WriteFile(filepath.Join(dir, "exchange.secret"), []byte(bookingPortalSecret), 0o600))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600))

	startChild := func(env ...string) *probe.Process {
		t.Helper()
		return probe.StartProcess(t, probe.ProcessConfig{
			Env:       append(os.Environ(), env...),
			WaitDelay: 6 * time.Second,
		}, os.Args[0], "-test.run=^TestBookingDelegation$")
	}

	rpcAddr := bookingFreeAddr(t)
	rpcProc := startChild(
		"TEST_BKG_ROLE=booking",
		"TEST_BKG_LISTEN="+rpcAddr,
		"TEST_BKG_DIR="+dir,
		"TEST_BKG_DSN="+dsn,
		"TEST_BKG_SCHEMA="+schema,
		"TEST_BKG_DB_ROLE="+role,
		"TEST_BKG_ISSUER="+provider.Issuer,
	)

	probe.WaitForRPC(t, (&bookingDelegationEnv{dir: dir, rpcAddr: rpcAddr}).dialRPC(t, "probe.test"))
	portalAddr := bookingFreeAddr(t)
	portalProc := startChild(
		"TEST_BKG_ROLE=portal",
		"TEST_BKG_LISTEN="+portalAddr,
		"TEST_BKG_TARGET="+rpcAddr,
		"TEST_BKG_DIR="+dir,
		"TEST_BKG_ISSUER="+provider.Issuer,
	)

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(httpsClient.CloseIdleConnections)

	waitBookingReady(t, httpsClient, portalAddr, rpcProc, portalProc)

	return &bookingDelegationEnv{
		owner:         owner,
		provider:      provider,
		role:          role,
		dir:           dir,
		rpcAddr:       rpcAddr,
		portalAddr:    portalAddr,
		rpcProc:       rpcProc,
		portalProc:    portalProc,
		httpsClient:   httpsClient,
		empToken:      provider.Access(t, "employee", "sess-b1", "booking-portal"),
		managerToken:  provider.SignAccess(t, map[string]any{"sub": "manager", "sid": "sess-m1", "aud": "booking-portal", "scope": "booking.read"}),
		readOnlyToken: provider.SignAccess(t, map[string]any{"sub": "employee", "sid": "sess-ro", "aud": "booking-portal", "scope": "booking.read"}),
		visitorToken:  provider.Access(t, "visitor", "sess-v1", "booking-portal"),
		inactiveToken: provider.Access(t, "inactive", "sess-i1", "booking-portal"),
	}
}

func (e *bookingDelegationEnv) dialRPC(t *testing.T, clientRole string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
	files := peer.TLS{
		CAFile:   filepath.Join(e.dir, "ca.pem"),
		CertFile: filepath.Join(e.dir, clientRole+".pem"),
		KeyFile:  filepath.Join(e.dir, clientRole+".key"),
	}
	conn, err := rpcclient.ConnectTLS("booking", c, rpcclient.Target{Target: e.rpcAddr, TimeoutMillis: 2000}, files, "server.test")
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (e *bookingDelegationEnv) postTo(t *testing.T, token, path, key, room string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+e.portalAddr+path, strings.NewReader(`{"room":"`+room+`"}`))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	resp, err := e.httpsClient.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (e *bookingDelegationEnv) post(t *testing.T, token, key, room string) (int, http.Header, []byte) {
	t.Helper()
	return e.postTo(t, token, reservations, key, room)
}

func (e *bookingDelegationEnv) get(t *testing.T, token, path string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+e.portalAddr+path, http.NoBody)
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := e.httpsClient.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (e *bookingDelegationEnv) delegatedWriteCtx(t *testing.T) context.Context {
	t.Helper()
	tok := e.provider.SignAccess(t, map[string]any{
		"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
		"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
	})
	return metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+tok))
}

func stopChildCleanly(t *testing.T, p *probe.Process, label string) string {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("%s exited with error: %v\n%s", label, err, p.Output())
	}
	return p.Output()
}

func (e *bookingDelegationEnv) testDelegationScopes(t *testing.T) {
	ctx := t.Context()
	rpcReq := &bookingv1.CreateReservationRequest{RequestKey: new(requestKey), Room: new("R1")}
	portalRPC := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test"))
	for _, scope := range []string{"booking.read", "booking.write"} {
		tok := e.provider.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": scope,
		})
		if _, err := portalRPC.CreateReservation(
			metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+tok)), rpcReq,
		); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("delegated token with scope %q returned %v, want PermissionDenied", scope, err)
		}
	}
	var rows int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&rows))
	if rows != 0 {
		t.Fatalf("missing-scope delegated RPC persisted %d rows", rows)
	}
}

func (e *bookingDelegationEnv) testPolicyAndRevocation(t *testing.T) {
	ctx := t.Context()
	beforeExchanges := e.provider.TokenExchanges()
	st, h, body := e.post(t, e.readOnlyToken, requestKey, "R1")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden")
	st, h, body = e.postTo(t, e.readOnlyToken, reservations+"?room=R2", requestKey, "R1")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden")
	if e.provider.TokenExchanges() != beforeExchanges {
		t.Fatal("read-only scope contacted token exchange")
	}

	st, h, body = e.postTo(t, e.empToken, reservations+"?room=R2", requestKey, "R1")
	var rows int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&rows))
	if exchanges := e.provider.TokenExchanges() - beforeExchanges; rows != 0 || exchanges != 0 {
		t.Fatalf("POST with query returned HTTP %d, created %d reservations and exchanged %d tokens", st, rows, exchanges)
	}
	probe.CheckDelegationProblem(t, st, h, body, http.StatusBadRequest, "invalid_request")

	st, h, body = e.post(t, e.empToken, requestKey, "R1")
	if exchanges := e.provider.TokenExchanges() - beforeExchanges; st != http.StatusCreated || h.Get("Cache-Control") != "no-store" || exchanges != 1 {
		t.Fatalf("delegated reserve exchanged %d tokens, returned HTTP %d: %s", exchanges, st, string(body))
	}
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	location := h.Get("Location")
	if created.ID == uuid.Nil() || location != reservations+"/"+created.ID.String() {
		t.Fatalf("unexpected created response: %+v loc=%q", created, location)
	}
	e.resID = created.ID.String()

	for _, tok := range []string{e.empToken, e.readOnlyToken, e.managerToken} {
		st, h, body = e.get(t, tok, location)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
			json.Unmarshal(body, &got) != nil || got.ID != e.resID || got.Room != "R1" {
			t.Fatalf("GET Location HTTP %d %s", st, string(body))
		}
	}
	st, h, body = e.get(t, e.visitorToken, location)
	probe.CheckDelegationProblem(t, st, h, body, http.StatusNotFound, "not_found", e.resID, "R1")

	st, h, body = e.post(t, e.empToken, uuid.New().String(), "R1")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusConflict, "conflict", e.resID, "R1")

	st, h, body = e.post(t, e.visitorToken, requestKey, "R1")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")
	st, h, body = e.post(t, e.inactiveToken, requestKey, "R1")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")

	_, err := e.owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R2}'
		WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `UPDATE office_staff SET rooms = '{R1,R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	for _, room := range []string{"R1", "R2"} {
		st, h, body = e.post(t, e.empToken, requestKey, room)
		probe.CheckDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")
	}
	st, h, body = e.get(t, e.empToken, location)
	probe.CheckDelegationProblem(t, st, h, body, http.StatusNotFound, "not_found", e.resID, "R1")

	_, err = e.owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R1,R2}'
		WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
	check(t, err)
	st, h, body = e.get(t, e.empToken, location)
	if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET after room restore HTTP %d: %s", st, string(body))
	}
	_, err = e.owner.Exec(ctx, "REVOKE INSERT ON reservations FROM "+e.role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, "GRANT INSERT ON reservations TO "+e.role); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})

	healthConn := e.dialRPC(t, "probe.test")
	if rpcclient.Ready(ctx, healthConn) {
		t.Fatal("booking RPC reported ready without reservation INSERT")
	}
	st, h, body = e.post(t, e.empToken, requestKey, "R1")
	var replayed struct {
		ID string `json:"id"`
	}
	if st != http.StatusCreated || json.Unmarshal(body, &replayed) != nil || replayed.ID != e.resID || h.Get("Location") != reservations+"/"+e.resID {
		t.Fatalf("replay recovery returned HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), e.resID)
	}
	st, h, body = e.post(t, e.empToken, requestKey, "R2")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", e.resID, "R1")
	_, err = e.owner.Exec(ctx, "GRANT INSERT ON reservations TO "+e.role)
	check(t, err)
	if !rpcclient.Ready(ctx, healthConn) {
		t.Fatal("booking RPC did not recover after restoring reservation INSERT")
	}
}

func (e *bookingDelegationEnv) testErrorTranslationAndCommitUnknown(t *testing.T) {
	ctx := t.Context()
	_, err := e.owner.Exec(ctx, `CREATE FUNCTION fail_bkg_57014() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
	END $$;
	CREATE TRIGGER trg_fail_bkg_57014 BEFORE INSERT ON reservations
	FOR EACH ROW EXECUTE FUNCTION fail_bkg_57014()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `DROP TRIGGER IF EXISTS trg_fail_bkg_57014 ON reservations; DROP FUNCTION IF EXISTS fail_bkg_57014()`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	observed := &observedBookingClient{key: uuid.New().String()}
	portal := e.anotherPortal(t, observed)
	st, h, body := portal.post(t, e.empToken, observed.key, "R2")
	observed.checkTimeout(t, true)
	probe.CheckDelegationProblem(t, st, h, body, http.StatusGatewayTimeout, "timeout", e.resID, observed.key, "R2", "statement timeout")
	var absent bool
	check(t, e.owner.QueryRow(ctx, "SELECT NOT EXISTS(SELECT FROM reservations WHERE request_key=$1)", observed.key).Scan(&absent))
	if !absent {
		t.Fatal("before-insert timeout persisted a reservation")
	}
	_, err = e.owner.Exec(ctx, `DROP TRIGGER trg_fail_bkg_57014 ON reservations; DROP FUNCTION fail_bkg_57014()`)
	check(t, err)

	portalRPC := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test"))

	_, err = e.owner.Exec(ctx, `CREATE FUNCTION fail_bkg_unclassified() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		RAISE EXCEPTION 'unclassified trigger failure' USING ERRCODE = '23514';
	END $$;
	CREATE TRIGGER trg_fail_bkg_unclassified BEFORE INSERT ON reservations
	FOR EACH ROW EXECUTE FUNCTION fail_bkg_unclassified()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `DROP TRIGGER IF EXISTS trg_fail_bkg_unclassified ON reservations; DROP FUNCTION IF EXISTS fail_bkg_unclassified()`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	var unclassifiedTrailer metadata.MD
	rejectedKey := uuid.New().String()
	_, unclassifiedErr := portalRPC.CreateReservation(e.delegatedWriteCtx(t), &bookingv1.CreateReservationRequest{
		RequestKey: new(rejectedKey),
		Room:       new("R2"),
	}, grpc.Trailer(&unclassifiedTrailer))
	if status.Code(unclassifiedErr) != codes.Internal || !peer.Uncommitted(unclassifiedTrailer) {
		t.Fatalf("before-insert rejection = %v trailer=%v, want Internal with uncommitted", unclassifiedErr, unclassifiedTrailer)
	}
	st, h, body = e.post(t, e.empToken, rejectedKey, "R2")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusInternalServerError, "internal", e.resID, "R1", rejectedKey, "unclassified trigger failure")
	check(t, e.owner.QueryRow(ctx, "SELECT NOT EXISTS(SELECT FROM reservations WHERE request_key=$1)", rejectedKey).Scan(&absent))
	if !absent {
		t.Fatal("uncommitted trailer contradicted a persisted reservation")
	}
	_, err = e.owner.Exec(ctx, `DROP TRIGGER trg_fail_bkg_unclassified ON reservations; DROP FUNCTION fail_bkg_unclassified()`)
	check(t, err)

	_, err = e.owner.Exec(ctx, `ALTER TABLE reservations ALTER CONSTRAINT
		reservations_customer_id_fkey DEFERRABLE INITIALLY DEFERRED`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `ALTER TABLE reservations ALTER CONSTRAINT
			reservations_customer_id_fkey NOT DEFERRABLE`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	holdTx, err := e.owner.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, holdTx) }()
	_, err = holdTx.Exec(ctx, "SELECT FROM customers WHERE subject = 'employee' FOR UPDATE")
	check(t, err)
	var commitTrailer metadata.MD
	_, commitErr := portalRPC.CreateReservation(e.delegatedWriteCtx(t), &bookingv1.CreateReservationRequest{
		RequestKey: new(uuid.New().String()),
		Room:       new("R2"),
	}, grpc.Trailer(&commitTrailer))
	if status.Code(commitErr) != codes.Internal || peer.Uncommitted(commitTrailer) {
		t.Fatalf("commit-unknown RPC = %v trailer=%v, want Internal without uncommitted", commitErr, commitTrailer)
	}
	st, h, body = e.post(t, e.empToken, uuid.New().String(), "R2")
	probe.CheckDelegationProblem(t, st, h, body, http.StatusInternalServerError, "outcome_unknown", e.resID, "R1")
	check(t, holdTx.Rollback(ctx))
	_, err = e.owner.Exec(ctx, `ALTER TABLE reservations ALTER CONSTRAINT
		reservations_customer_id_fkey NOT DEFERRABLE`)
	check(t, err)

	var count int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&count))
	if count != 1 {
		t.Fatalf("got %d reservations, want 1", count)
	}
}

func (e *bookingDelegationEnv) testLostReply(t *testing.T) {
	ctx := t.Context()
	_, err := e.owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R1,R2,Control}'
		WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
	check(t, err)

	key := uuid.New().String()
	var calls atomic.Int32
	type commit struct {
		id   string
		seen time.Time
	}
	visible := make(chan commit, 1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	fixture := *e
	fixture.startObservedRPC(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		create, ok := req.(*bookingv1.CreateReservationRequest)
		if !ok || create.GetRequestKey() != key {
			return next(ctx, req)
		}
		if calls.Add(1) != 1 {
			return next(ctx, req)
		}
		reply, err := next(ctx, req)
		if err == nil {
			created, ok := reply.(*bookingv1.CreateReservationResponse)
			var id string
			readErr := e.owner.QueryRow(ctx, `SELECT reservation_id FROM reservations JOIN customers ON customer_id = account_id
				WHERE subject = 'employee' AND office = 'west' AND request_key = $1 AND room = 'R2'`, key).Scan(&id)
			if ok && readErr == nil && ctx.Err() == nil && id == created.GetId() {
				visible <- commit{id: id, seen: time.Now()}
			}
			<-release
		}
		return reply, err
	})
	observed := &observedBookingClient{key: key}
	first := fixture.anotherPortal(t, observed)
	second := fixture.anotherPortal(t, nil)
	if st, _, _ := first.post(t, e.empToken, uuid.New().String(), "Control"); st != http.StatusCreated {
		t.Fatalf("undelayed creation returned HTTP %d", st)
	}

	earliestDeadline := time.Now().Add(bookingRPCTimeout)
	st, h, body := first.post(t, e.empToken, key, "R2")
	observed.checkTimeout(t, false)
	var id string
	select {
	case row := <-visible:
		if !row.seen.Before(earliestDeadline) {
			t.Fatal("reservation visibility was not confirmed within the RPC budget")
		}
		id = row.id
	default:
		t.Fatal("committed reservation matching the successful RPC reply was not visible before timeout")
	}
	probe.CheckDelegationProblem(t, st, h, body, http.StatusInternalServerError, "outcome_unknown",
		id, key, "R2", e.empToken, bookingPortalSecret, fixture.rpcAddr)
	if n := calls.Load(); n != 1 {
		t.Fatalf("handler entered %d times before explicit replay, want 1", n)
	}
	unblock()

	st, h, body = second.post(t, e.empToken, key, "R2")
	if n := calls.Load(); n != 2 {
		t.Fatalf("handler entered %d times after explicit replay, want 2", n)
	}
	var created api.Created
	location := h.Get("Location")
	if st != http.StatusCreated || json.Unmarshal(body, &created) != nil || created.ID != id || location != reservations+"/"+id {
		t.Fatalf("explicit replay did not restore the committed reservation and Location (HTTP %d)", st)
	}
	st, _, body = second.get(t, e.empToken, location)
	var got api.Reservation
	if st != http.StatusOK || json.Unmarshal(body, &got) != nil || got.ID != id || got.Room != "R2" {
		t.Fatalf("GET Location did not restore the original room (HTTP %d)", st)
	}
	var byKey, byRoom int
	check(t, e.owner.QueryRow(ctx, `SELECT count(*) FILTER (WHERE subject = 'employee' AND request_key = $1),
		count(*) FILTER (WHERE room = 'R2') FROM reservations JOIN customers ON customer_id = account_id
		WHERE office = 'west'`, key).Scan(&byKey, &byRoom))
	if byKey != 1 || byRoom != 1 {
		t.Fatalf("reservations by scoped key = %d, by room = %d, want one each", byKey, byRoom)
	}
}

func (e *bookingDelegationEnv) testReadinessAndShutdownLogs(t *testing.T) {
	ctx := t.Context()
	_, err := e.owner.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON office_staff FROM "+e.role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, "GRANT UPDATE (lock_anchor) ON office_staff TO "+e.role); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	healthClient := health.NewHealthClient(e.dialRPC(t, "probe.test"))
	hc, err := healthClient.Check(ctx, &health.HealthCheckRequest{})
	check(t, err)
	if hc.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("RPC health without lock_anchor UPDATE = %v, want NOT_SERVING", hc.GetStatus())
	}
	client := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test"))
	req := &bookingv1.CreateReservationRequest{RequestKey: new(requestKey), Room: new("R1")}
	var trailer metadata.MD
	_, err = client.CreateReservation(e.delegatedWriteCtx(t), req, grpc.Trailer(&trailer))
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "Unavailable" || !peer.Uncommitted(trailer) {
		t.Fatalf("reservation without lock grant = %v, want uncommitted Unavailable", err)
	}
	_, err = e.owner.Exec(ctx, "GRANT UPDATE (lock_anchor) ON office_staff TO "+e.role)
	check(t, err)
	hc, err = healthClient.Check(ctx, &health.HealthCheckRequest{})
	check(t, err)
	if hc.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("RPC health after lock grant = %v, want SERVING", hc.GetStatus())
	}
	replayed, err := client.CreateReservation(e.delegatedWriteCtx(t), req)
	check(t, err)
	if replayed.GetId() != e.resID {
		t.Fatal("reservation replay changed identity after lock grant")
	}

	rpcLogs := stopChildCleanly(t, e.rpcProc, "booking rpc")
	portalLogs := stopChildCleanly(t, e.portalProc, "booking portal")
	for _, secret := range []string{bookingPortalSecret, e.empToken, e.visitorToken, e.inactiveToken, e.resID, requestKey, "permission denied for table", "office_staff"} {
		if secret != "" && (strings.Contains(rpcLogs, secret) || strings.Contains(portalLogs, secret)) {
			t.Fatal("booking logs exposed a private value")
		}
	}
	for _, want := range []struct{ phase, outcome, cause string }{
		{"ready", "unavailable", "42501"},
		{"write", "unavailable", "42501"},
		{"write", "conflict", "occupied"},
	} {
		found := false
		for line := range strings.Lines(rpcLogs) {
			if strings.Contains(line, `"phase":"`+want.phase+`"`) && strings.Contains(line, `"outcome":"`+want.outcome+`"`) && strings.Contains(line, `"cause":"`+want.cause+`"`) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("missing booking diagnostic %+v", want)
		}
	}
	if !strings.Contains(rpcLogs, `"msg":"rpc"`) || !strings.Contains(rpcLogs, `"handler_code":"PermissionDenied"`) {
		t.Fatalf("missing expected RPC denial logs in booking RPC logs:\n%s", rpcLogs)
	}
}

func TestBookingDelegation(t *testing.T) {
	switch os.Getenv("TEST_BKG_ROLE") {
	case "booking":
		serveBookingRPCChild(t)
		return
	case "portal":
		serveBookingPortalChild(t)
		return
	}

	env := newBookingDelegationEnv(t)
	env.testDelegationScopes(t)
	env.testPolicyAndRevocation(t)
	env.testErrorTranslationAndCommitUnknown(t)
	t.Run("LostReply", env.testLostReply)
	env.testReadinessAndShutdownLogs(t)
}
