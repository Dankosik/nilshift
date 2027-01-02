//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/integration/gen/invitesv1"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/peertest"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/rpc/peerapi"
	"example.com/backend/internal/platform/rpc/pgpeer"
	"example.com/backend/internal/platform/rpc/pgrpc"
	"example.com/backend/internal/platform/service"
)

type dropProxy struct {
	ln        net.Listener
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
}

func startDropProxy(t *testing.T, target string) *dropProxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pCtx, pCancel := context.WithCancel(t.Context())
	p := &dropProxy{
		ln:     ln,
		cancel: pCancel,
		conns:  make(map[net.Conn]struct{}),
	}
	p.wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Go(func() {
				p.handle(pCtx, target, client)
			})
		}
	})
	t.Cleanup(p.Close)
	return p
}

func (p *dropProxy) handle(ctx context.Context, target string, client net.Conn) {
	upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp", target)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	p.conns[client] = struct{}{}
	p.conns[upstream] = struct{}{}
	p.mu.Unlock()

	defer func() {
		_ = client.Close()
		_ = upstream.Close()
		p.mu.Lock()
		delete(p.conns, client)
		delete(p.conns, upstream)
		p.mu.Unlock()
	}()

	var done sync.WaitGroup
	done.Go(func() {
		if _, err := io.Copy(upstream, client); err != nil {
			_ = upstream.Close()
			_ = client.Close()
			return
		}
		if tc, ok := upstream.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		} else {
			_ = upstream.Close()
		}
	})
	done.Go(func() {
		if _, err := io.Copy(client, upstream); err != nil {
			_ = client.Close()
			_ = upstream.Close()
			return
		}
		if tc, ok := client.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		} else {
			_ = client.Close()
		}
	})
	done.Wait()
}

func (p *dropProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *dropProxy) Close() {
	p.closeOnce.Do(func() {
		p.cancel()
		_ = p.ln.Close()
		p.mu.Lock()
		p.closed = true
		conns := slices.Collect(maps.Keys(p.conns))
		clear(p.conns)
		p.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
		p.wg.Wait()
	})
}

type invitationRPC struct {
	invitesv1.UnimplementedTeamServiceServer
	service *invitations.Service
	link    *dropProxy
}

func (s *invitationRPC) Invite(ctx context.Context, req *invitesv1.InviteRequest) (*invitesv1.InviteResponse, error) {
	dns, ok := peer.Identity(ctx)
	if !ok {
		return nil, status.Error(codes.PermissionDenied, "forbidden")
	}
	member, err := s.service.Member(ctx, invitations.Subject{Issuer: "urn:team:workload", Name: dns})
	if err != nil {
		return nil, pgrpc.Errors{}.TransactionError(ctx, err, rejection)
	}
	got, err := s.service.Create(ctx, member, req.GetKey(), invitations.Invite{Email: req.GetEmail()})
	if err != nil {
		return nil, pgrpc.Errors{}.TransactionError(ctx, err, rejection)
	}
	if !got.Replayed() {
		s.link.Close()
	}
	return &invitesv1.InviteResponse{Id: got.Body().ID, Replayed: got.Replayed()}, nil
}

func rejection(err error) error {
	switch {
	case errors.Is(err, command.ErrDenied):
		return status.Error(codes.PermissionDenied, "forbidden")
	case errors.Is(err, command.ErrInvalid), errors.Is(err, invitations.ErrInvalidEmail):
		return status.Error(codes.InvalidArgument, "invalid request")
	case errors.Is(err, idempotency.ErrMismatch):
		return status.Error(codes.FailedPrecondition, "different intent")
	}
	return nil
}

func runInvitations(ctx context.Context, cfg pgpeer.Config, teamID string, methods peerapi.Methods, link *dropProxy) error {
	opts := pgpeer.Options{Name: "invitations", Database: pgpeer.Application(postgres.DefaultWriteBudget()), Methods: methods}
	opts.Preflight = func(ctx context.Context, pool *pgxpool.Pool) error {
		return invitations.Checks(pool).Schema(ctx)
	}
	ready := func(ctx context.Context, pool *pgxpool.Pool) error {
		return invitations.Checks(pool).Access(ctx)
	}
	mount := func(pool *pgxpool.Pool, life *proc.Scope) (func(*grpc.Server), error) {
		s, err := invitations.Attach(life, pool, teamID, cfg.RPC.Server.TimeoutMillis)
		if err != nil {
			return nil, err
		}
		return func(g *grpc.Server) {
			invitesv1.RegisterTeamServiceServer(g, &invitationRPC{service: s, link: link})
		}, nil
	}
	return pgpeer.Run(ctx, cfg, opts, ready, mount)
}

func inviteMethods(name string) ([]string, bool) {
	switch name {
	case "batch.test":
		return []string{invitesv1.TeamService_Invite_FullMethodName}, true
	case "probe.test":
		return nil, true
	default:
		return nil, false
	}
}

func runInvitationRPC(t *testing.T, db *postgrestest.Database) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	s := openTeam(t, ctx, db)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := s.control.Exec(ctx, sql, args...)
		check(err)
	}
	dir := peertest.WriteStandardPKI(t, time.Now(), "batch.test", "probe.test")
	reserved, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	check(err)
	target := reserved.Addr().String()
	check(reserved.Close())
	cfg := pgpeer.Config{Postgres: s.db, RPC: peerapi.Config{
		Server: service.Server{ListenOn: target, TimeoutMillis: 3000, MaxConcurrent: 4, MaxBytes: 4096, ShutdownWaitMillis: 6000},
		TLS:    peertest.TLSFiles(dir, "server"), AllowedPeers: []string{"batch.test", "probe.test"},
	}}
	startup := func(want error) {
		t.Helper()
		if err := runInvitations(ctx, cfg, s.id, inviteMethods, nil); !errors.Is(err, want) {
			t.Fatalf("startup returned %v, want %v", err, want)
		}
	}
	const (
		breakSchema   = "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at DROP DEFAULT"
		restoreSchema = "ALTER TABLE app.request_receipt ALTER COLUMN accepted_at SET DEFAULT clock_timestamp()"
		revokeMember  = "REVOKE SELECT ON app.invitation_accounts FROM invitations_app"
		grantMember   = "GRANT SELECT ON app.invitation_accounts TO invitations_app"
		revokeJob     = "REVOKE INSERT (args) ON app.river_job FROM invitations_app"
		grantJob      = "GRANT INSERT (args) ON app.river_job TO invitations_app"
	)
	exec(breakSchema)
	startup(postgres.ErrTarget)
	exec(restoreSchema)
	exec(revokeMember)
	startup(postgres.ErrTarget)
	exec(grantMember)
	exec(revokeJob)
	startup(postgres.ErrTarget)
	exec(grantJob)

	link := startDropProxy(t, target)
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runInvitations(run, cfg, s.id, inviteMethods, link) }()
	defer func() { stop(); check(<-done) }()
	connect := func(name, addr string) *grpc.ClientConn {
		t.Helper()
		conn, err := rpcclient.ConnectWorkerTLS("team", 4096, service.Peer{Target: addr, TimeoutMillis: 6000}, peertest.TLSFiles(dir, name), "server.test")
		check(err)
		t.Cleanup(func() { check(conn.Close()) })
		return conn
	}
	monitor := connect("probe.test", target)
	health := func(want healthpb.HealthCheckResponse_ServingStatus) {
		t.Helper()
		reply, err := healthpb.NewHealthClient(monitor).Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true))
		check(err)
		if reply.GetStatus() != want {
			t.Fatalf("health returned %s, want %s", reply.GetStatus(), want)
		}
	}
	health(healthpb.HealthCheckResponse_SERVING)
	exec(breakSchema)
	exec(revokeMember)
	health(healthpb.HealthCheckResponse_NOT_SERVING)
	exec(grantMember)
	health(healthpb.HealthCheckResponse_SERVING)
	exec(restoreSchema)

	client := invitesv1.NewTeamServiceClient(connect("batch.test", target))
	req := &invitesv1.InviteRequest{Key: uuid.New().String(), Email: "alex@example.test"}
	denied := func(c context.Context, caller invitesv1.TeamServiceClient, request *invitesv1.InviteRequest, want codes.Code, uncommitted bool) {
		t.Helper()
		var md metadata.MD
		reply, err := caller.Invite(c, request, grpc.Trailer(&md))
		if reply != nil || status.Code(err) != want || peer.Uncommitted(md) != uncommitted {
			t.Fatalf("got reply=%t code=%v uncommitted=%t, want no reply, %v uncommitted=%t", reply != nil, status.Code(err), peer.Uncommitted(md), want, uncommitted)
		}
	}
	denied(ctx, client, req, codes.PermissionDenied, false)
	exec("INSERT INTO app.invitation_accounts VALUES ('urn:team:workload','batch.test',$1)", s.account)
	s.state(t, ctx, 0, req.GetKey())
	denied(ctx, invitesv1.NewTeamServiceClient(connect("batch.test", link.Addr())), req, codes.Unavailable, false)
	saved := s.state(t, ctx, 1, req.GetKey())
	reply, err := client.Invite(ctx, req)
	check(err)
	if reply.GetId() != saved.id || !reply.GetReplayed() {
		t.Fatal("RPC replay lost the original decision")
	}
	member, err := s.direct.Member(ctx, s.subject)
	check(err)
	got, err := s.direct.Create(ctx, member, req.GetKey(), invitations.Invite{Email: req.GetEmail()})
	check(err)
	if got.Body().ID != saved.id || !got.Replayed() || got.Status() != http.StatusCreated {
		t.Fatal("Go replay lost the original decision")
	}
	replayed := bearertest.Write{
		Method: http.MethodPost,
		Target: "https://team.test/v1/invitations",
		Key:    req.GetKey(),
		JSON:   `{"email":"alex@example.test"}`,
	}.Send(ctx, s.handler, s.token)
	var body invitations.Created
	check(json.Unmarshal(replayed.Body.Bytes(), &body, json.RejectUnknownMembers(true)))
	if replayed.Code != http.StatusCreated || body.ID != saved.id || replayed.Header().Get("Idempotency-Replayed") != "true" || s.state(t, ctx, 1, req.GetKey()) != saved {
		t.Fatal("HTTP replay lost the decision or changed the queued job")
	}

	next := &invitesv1.InviteRequest{Key: uuid.New().String(), Email: req.GetEmail()}
	exec(revokeJob)
	health(healthpb.HealthCheckResponse_NOT_SERVING)
	denied(ctx, client, next, codes.Unavailable, true)
	if s.state(t, ctx, 1, req.GetKey()) != saved {
		t.Fatal("failed job insert modified earlier invitation or work")
	}
	exec(grantJob)
	health(healthpb.HealthCheckResponse_SERVING)
	exec("ALTER TABLE app.invitations ADD CONSTRAINT one_per_email UNIQUE (email) DEFERRABLE INITIALLY DEFERRED")
	denied(ctx, client, next, codes.Unavailable, true)
	if s.state(t, ctx, 1, req.GetKey()) != saved {
		t.Fatal("aborted commit left queued work")
	}
	exec("ALTER TABLE app.invitations DROP CONSTRAINT one_per_email")
	fresh, err := client.Invite(ctx, next)
	check(err)
	second := s.state(t, ctx, 2, next.GetKey())
	if fresh.GetReplayed() || fresh.GetId() != second.id || fresh.GetId() == saved.id {
		t.Fatal("failed attempt consumed the key")
	}
}
