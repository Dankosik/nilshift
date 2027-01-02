//go:build integration

package shipments_test

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.yaml.in/yaml/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthserver "google.golang.org/grpc/health"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/delegatedrpc"
	"example.com/backend/internal/platform/rpc/delegation"
	delegatedportal "example.com/backend/internal/platform/rpc/delegation/portal"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/bearerhttp"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/integration/shipments/gen/shipmentsv1"
	"example.com/backend/tests/integration/shipments/owner"
	"example.com/backend/tests/integration/shipments/portal"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func address(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	check(t, l.Close())
	return l.Addr().String()
}

func start(t *testing.T, run func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

const (
	peerName = "portal.test"
	clientID = "shipments-portal"
	audience = "shipments-rpc"
)

type disconnectAfterCommit struct {
	owner.Server
	link *probe.CountingProxy
}

func (s *disconnectAfterCommit) CreateShipment(ctx context.Context, req *shipmentsv1.CreateShipmentRequest) (*shipmentsv1.CreateShipmentResponse, error) {
	reply, err := s.Server.CreateShipment(ctx, req)
	if err == nil {
		s.link.Close()
	}
	return reply, err
}

func waitOwner(t *testing.T, dir, addr string) {
	t.Helper()
	conn, err := rpcclient.ConnectTLS("shipments", rpcclient.Caller{ListenOn: "127.0.0.1:9971", TimeoutMillis: 2500, MaxBytes: 4096},
		rpcclient.Target{Target: addr, TimeoutMillis: 1800}, peertest.TLSFiles(dir, peerName), "server.test")
	check(t, err)
	defer conn.Close()
	wait, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	state, err := health.NewHealthClient(conn).Check(wait, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
	check(t, err)
	if state.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatal("owner not ready")
	}
}

func startReplica(t *testing.T, dir string, cfg delegatedrpc.Config) string {
	t.Helper()
	binary, file := dir+"/shipments", dir+"/shipments.yaml"
	if output, err := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "./cmd/owner").CombinedOutput(); err != nil {
		t.Fatalf("build owner: %v\n%s", err, output)
	}
	cfg.Server.ListenOn = address(t)
	data, err := yaml.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(file, data, 0o600))
	process := probe.StartProcess(t, probe.ProcessConfig{}, binary, "-f", file)
	t.Cleanup(func() {
		if err := process.Stop(); err != nil {
			t.Errorf("owner process: %v\n%s", err, process.Output())
		}
	})
	waitOwner(t, dir, cfg.Server.ListenOn)
	return cfg.Server.ListenOn
}

func startHost(t *testing.T, cfg delegatedrpc.Config, trust *identity.Trust, pool *pgxpool.Pool) string {
	t.Helper()
	opts := owner.Options()
	guard, err := delegation.NewServer(trust, delegation.ServerConfig{Audience: cfg.Audience, Peers: opts.Peers, Scopes: opts.Scopes})
	check(t, err)
	check(t, guard.Ready(t.Context()))
	creds, err := cfg.TLS.ServerCredentials(guard.AllowedPeers())
	check(t, err)
	return peertest.StartServer(t, func(g *grpc.Server) {
		shipmentsv1.RegisterShipmentServiceServer(g, &owner.Server{Pool: pool})
		health.RegisterHealthServer(g, healthserver.NewServer())
	}, grpc.Creds(creds), grpc.MaxRecvMsgSize(4096), grpc.MaxSendMsgSize(4096),
		grpc.UnaryInterceptor(guard.UnaryServerInterceptor()),
		grpc.StreamInterceptor(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
			return status.Error(codes.Unimplemented, "unary only")
		}))
}

func TestShipmentOwner(t *testing.T) {
	db := pgtest.Start(t)
	db.Prepare(t, "shipments", "app")
	ctx, end := context.WithTimeout(t.Context(), 60*time.Second)
	defer end()
	admin, err := pgx.Connect(ctx, db.AdminDSN("shipments"))
	check(t, err)
	defer admin.Close(ctx)
	schema, err := os.ReadFile("../../../internal/platform/idempotency/schema.sql")
	check(t, err)
	_, err = admin.Exec(ctx, string(schema)+`
		CREATE TABLE app.dispatchers (issuer text, subject text, id uuid PRIMARY KEY, active boolean NOT NULL,
			lock_anchor boolean GENERATED ALWAYS AS (true) VIRTUAL, UNIQUE(issuer,subject));
		CREATE TABLE app.shipments (id uuid PRIMARY KEY, dispatcher uuid REFERENCES app.dispatchers(id), description text NOT NULL);
		GRANT SELECT ON app.dispatchers TO shipments_app;
		GRANT SELECT, INSERT ON app.shipments TO shipments_app;`)
	check(t, err)
	provider := identitytest.New(t, "customer", clientID, "shipments.read shipments.write")
	_, err = admin.Exec(ctx, "INSERT INTO app.dispatchers(issuer,subject,id,active) VALUES ($1,'operator',$2,true)", provider.Issuer, uuid.New().String())
	check(t, err)
	dir := t.TempDir()
	check(t, mtls.Write(dir, peerName))
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw})
	check(t, os.WriteFile(dir+"/issuer.pem", cert, 0o600))
	cfg := delegatedrpc.Config{
		Server:   service.Server{ListenOn: address(t), TimeoutMillis: 1500, MaxConcurrent: 4, MaxBytes: 4096, ShutdownWaitMillis: 5000},
		Postgres: db.Config("shipments_app"), TLS: peertest.TLSFiles(dir, "server"),
		Trust: identity.TrustSource{Issuer: provider.Issuer, CAFile: dir + "/issuer.pem"}, Audience: audience,
	}
	opts := owner.Options()
	startup, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	if err := delegatedrpc.Run(startup, cfg, opts, owner.Check, owner.Mount); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("owner startup without dispatcher lock privilege: %v", err)
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE (lock_anchor) ON app.dispatchers TO shipments_app")
	check(t, err)
	provider.Down(true)
	err = delegatedrpc.Run(ctx, cfg, opts, owner.Check, owner.Mount)
	if _, cause := pgpeer.Failure(err); !errors.Is(err, identity.ErrUnavailable) || cause != "trust_unavailable" {
		t.Fatalf("owner startup without user trust: %v", err)
	}
	provider.Down(false)
	cfg.Postgres.WriteLockTimeoutMillis = 1250
	cfg.Postgres.WriteStatementTimeoutMillis = 1300
	link := probe.StartCountingProxy(t, cfg.Server.ListenOn)
	start(t, func(ctx context.Context) error {
		return delegatedrpc.Run(ctx, cfg, opts, owner.Check, func(pool *pgxpool.Pool, _ *proc.Scope) (func(*grpc.Server), error) {
			handler := &disconnectAfterCommit{Pool: pool, link: link}
			return func(g *grpc.Server) {
				shipmentsv1.RegisterShipmentServiceServer(g, handler)
			}, nil
		})
	})
	waitOwner(t, dir, cfg.Server.ListenOn)
	replicaConfig := cfg
	replicaConfig.Postgres.LockTimeoutMillis = 1250
	replicaConfig.Postgres.StatementTimeoutMillis = 1300
	replica := startReplica(t, dir, replicaConfig)
	token := provider.Access(t, "operator", "device", clientID)
	trust, err := identity.OpenTrust(cfg.Trust)
	check(t, err)
	t.Cleanup(trust.Close)
	access, err := trust.Access(ctx, token, identity.Profile{ClientID: "customer", Audience: clientID})
	check(t, err)
	pool, err := postgres.NewPool(ctx, "shipments", cfg.Postgres)
	check(t, err)
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "UPDATE app.dispatchers SET active=true"); !postgres.IsInsufficientPrivilege(err) {
		t.Fatalf("dispatcher update did not fail with insufficient privilege: %v", err)
	}
	key := uuid.New().String()
	roots, err := tlsroots.LoadFile(cfg.TLS.CAFile)
	check(t, err)
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}}}
	defer client.CloseIdleConnections()
	secret := probe.Password()
	secretFile := dir + "/exchange-secret"
	check(t, os.WriteFile(secretFile, secret, 0o600))
	provider.EnableTokenExchange(clientID, string(secret), time.Minute, audience)
	open := func(target string) string {
		endpoint := address(t)
		server := bearerhttp.Config{
			ListenOn: endpoint, TimeoutMillis: 2500, MaxConcurrent: 4, MaxBytes: 4096, ShutdownWaitMillis: 6000,
			TLS:      web.TLS{CertFile: cfg.TLS.CertFile, KeyFile: cfg.TLS.KeyFile},
			Identity: identity.BearerConfig{TrustSource: cfg.Trust, Profile: identity.Profile{ClientID: "customer", Audience: clientID}},
		}
		exchange := delegatedportal.ExchangeConfig{ClientID: clientID, ClientSecretFile: secretFile, Timeout: time.Second, MaxBytes: 8192}
		ownerEndpoint := delegatedportal.Endpoint{Name: "shipments", Audience: audience, TLS: peertest.TLSFiles(dir, peerName), ServerName: "server.test", Peer: rpcclient.Target{Target: target, TimeoutMillis: 1800}}
		start(t, func(ctx context.Context) error { return portal.Run(ctx, server, exchange, ownerEndpoint) })
		base := "https://" + endpoint
		_, err := backoff.Retry(ctx, func() (bool, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/readyz", http.NoBody)
			if err != nil {
				return false, err
			}
			resp := probe.SendWith(client, req, 4096)
			if resp.Status != 200 {
				return false, errors.New("portal not ready")
			}
			return true, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(5*time.Second))
		check(t, err)
		return base
	}
	first, second := open(link.Addr()), open(replica)
	host := open(startHost(t, cfg, trust, pool))
	reader := provider.SignAccess(t, map[string]any{"sub": "operator", "scope": "shipments.read"})
	createShipment(t, client, first, reader, key, "", 403)
	if provider.TokenExchanges() != 0 {
		t.Fatal("insufficient scope reached exchange")
	}
	var requests sync.WaitGroup
	defer requests.Wait()
	begin := func(endpoint, description string) <-chan probe.HTTPResult {
		req := shipmentRequest(t, endpoint, token, key, description)
		done := make(chan probe.HTTPResult, 1)
		requests.Go(func() { done <- probe.SendWith(client, req, 4096) })
		return done
	}
	const waiting = `SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`
	revokeDuringRequest := func(revoke, description string, hidden ...string) {
		t.Helper()
		_, err := admin.Exec(ctx, revoke)
		check(t, err)
		denied := begin(second, description)
		pgtest.AwaitSQL(t, admin, time.Second, 5*time.Millisecond, waiting)
		_, err = admin.Exec(ctx, "COMMIT")
		check(t, err)
		resp := <-denied
		check(t, resp.Err)
		probe.CheckDelegationProblem(t, resp.Status, resp.Header, resp.Body, 403, "forbidden", append(hidden, description, key)...)
	}
	for _, revoke := range []string{
		"BEGIN; UPDATE app.dispatchers SET active=false",
		"BEGIN; UPDATE app.dispatchers SET subject='replacement'",
	} {
		revokeDuringRequest(revoke, "pallet")
		var empty bool
		check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.shipments) AND NOT EXISTS(TABLE app.request_receipt)`).Scan(&empty))
		if !empty {
			t.Fatal("revocation left a shipment or receipt")
		}
		_, err = admin.Exec(ctx, "UPDATE app.dispatchers SET active=true, subject='operator'")
		check(t, err)
	}

	_, err = admin.Exec(ctx, `CREATE FUNCTION app.pause_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(1); RETURN NEW; END $$;
		CREATE CONSTRAINT TRIGGER pause_commit AFTER INSERT ON app.shipments
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.pause_commit();
		SELECT pg_advisory_lock(1)`)
	check(t, err)
	lost := begin(first, "pallet")
	pgtest.AwaitSQL(t, admin, time.Second, 5*time.Millisecond, waiting)
	tag, err := admin.Exec(ctx, `UPDATE app.dispatchers SET active=false
		WHERE id IN (SELECT id FROM app.dispatchers FOR NO KEY UPDATE SKIP LOCKED)`)
	check(t, err)
	if tag.RowsAffected() != 0 {
		t.Fatal("dispatcher revoked before shipment commit")
	}
	_, err = admin.Exec(ctx, "SELECT pg_advisory_unlock(1)")
	check(t, err)
	resp := <-lost
	check(t, resp.Err)
	probe.CheckDelegationProblem(t, resp.Status, resp.Header, resp.Body, 500, "outcome_unknown", "pallet", key)
	var committed string
	check(t, admin.QueryRow(ctx, "SELECT id FROM app.shipments").Scan(&committed))
	for _, description := range []string{"pallet", "parcel"} {
		revokeDuringRequest(`BEGIN; LOCK TABLE app.request_receipt IN ACCESS EXCLUSIVE MODE;
			UPDATE app.dispatchers SET issuer='replacement'`, description, committed)
		_, err = admin.Exec(ctx, "UPDATE app.dispatchers SET issuer=$1", provider.Issuer)
		check(t, err)
	}
	_, err = admin.Exec(ctx, "UPDATE app.dispatchers SET active=false")
	check(t, err)
	createShipment(t, client, second, token, key, "pallet", 403)
	createShipment(t, client, second, token, key, "parcel", 403)
	createShipment(t, client, host, token, key, "pallet", 403)
	createShipment(t, client, host, token, key, "parcel", 403)
	_, err = admin.Exec(ctx, "UPDATE app.dispatchers SET active=true")
	check(t, err)
	recovered := createShipment(t, client, second, token, key, "pallet", 201)
	checkShipment(t, client, second, reader, recovered, "pallet")
	createShipment(t, client, second, token, key, "parcel", 422)
	if replay := createShipment(t, client, host, token, key, "pallet", 201); replay != committed {
		t.Fatal("host replay lost the original decision")
	}
	checkShipment(t, client, host, reader, recovered, "pallet")
	createShipment(t, client, host, token, key, "parcel", 422)

	changeReceiptStatus := func(from, to int) {
		t.Helper()
		tag, err := admin.Exec(ctx, `UPDATE app.request_receipt SET http_status=$3
			WHERE operation='shipments.create' AND idempotency_key=$1 AND http_status=$2`, key, from, to)
		check(t, err)
		if tag.RowsAffected() != 1 {
			t.Fatalf("changed %d shipment receipts from %d to %d, want one", tag.RowsAffected(), from, to)
		}
	}
	changeReceiptStatus(201, 202)
	resp = <-begin(second, "pallet")
	check(t, resp.Err)
	probe.CheckDelegationProblem(t, resp.Status, resp.Header, resp.Body, 500, "outcome_unknown", committed, "pallet", key)
	changeReceiptStatus(202, 201)
	if restored := createShipment(t, client, second, token, key, "pallet", 201); restored != committed {
		t.Fatalf("restored receipt returned shipment %s, want %s", restored, committed)
	}

	id, err := owner.Create(ctx, pool, access, key, "pallet")
	check(t, err)
	visible, err := owner.List(ctx, pool, access)
	check(t, err)
	if len(visible) != 1 || visible[0].ID != committed || visible[0].Description != "pallet" {
		t.Fatal("owner-only collection did not include the committed shipment")
	}
	var rows, receipts int
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.shipments),(SELECT count(*) FROM app.request_receipt)`).Scan(&rows, &receipts))
	if id != committed || recovered != committed || rows != 1 || receipts != 1 {
		t.Fatalf("direct %s, recovered %s, committed %s, shipments %d, receipts %d", id, recovered, committed, rows, receipts)
	}
	_, err = admin.Exec(ctx, "DELETE FROM app.shipments WHERE id=$1", committed)
	check(t, err)
	resp = <-begin(second, "parcel")
	check(t, resp.Err)
	probe.CheckDelegationProblem(t, resp.Status, resp.Header, resp.Body, 500, "outcome_unknown", committed, "parcel", key)
}
