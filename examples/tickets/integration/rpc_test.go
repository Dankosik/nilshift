//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/tickets/internal/svc"
	"example.com/backend/examples/tickets/rpc"
	"example.com/backend/examples/tickets/rpc/gen/ticketsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/tickettest"
)

const (
	portalPeer  = "portal.test"
	portalID    = "portal-api"
	rpcAudience = "tickets-rpc"
)

type ticketRPC struct {
	site      *apiFixture
	trust     *identity.Trust
	exchanger *delegation.Exchanger
	dir, addr string
	client    ticketsv1.TicketsServiceClient
}

func newTicketRPC(t *testing.T, site *apiFixture) *ticketRPC {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "tickets", site.Config.Postgres)
	tickettest.Check(t, err)
	t.Cleanup(pool.Close)
	trust, err := identity.OpenTrust(site.Config.Identity.TrustSource)
	tickettest.Check(t, err)
	t.Cleanup(trust.Close)
	const secret = "portal-secret-canary"
	site.provider.EnableTokenExchange(portalID, secret, time.Minute, rpcAudience)
	exchanger, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: portalID, ClientSecret: secret, Timeout: time.Second, MaxBytes: 8192,
		Targets: map[string]delegation.Target{"tickets": {Audience: rpcAudience}},
	})
	tickettest.Check(t, err)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	tickettest.Check(t, err)
	addr := listener.Addr().String()
	tickettest.Check(t, listener.Close())
	dir := peertest.WriteStandardPKI(t, time.Now(), portalPeer, "probe.test", "other.test")
	server, err := ticketsrpc.NewServer(ctx, ticketsrpc.ServerConfig{
		Server: service.Server{ListenOn: addr, TimeoutMillis: 2500, MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000},
		TLS:    peertest.TLSFiles(dir, "server"), TenantID: tickettest.TenantID, Audience: rpcAudience,
		Peers: map[string]delegation.PeerPolicy{
			portalPeer: {ClientID: portalID, Methods: map[string]delegation.Grant{
				ticketsv1.TicketsService_Reassign_FullMethodName: delegation.RequiresUser,
				health.Health_Check_FullMethodName:               delegation.ServiceOnly,
			}},
			"probe.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
			"other.test": {ClientID: "other-api", Methods: map[string]delegation.Grant{
				ticketsv1.TicketsService_Reassign_FullMethodName: delegation.RequiresUser,
			}},
		},
	}, trust, svc.Service{Pool: pool})
	tickettest.Check(t, err)
	done := make(chan error, 1)
	go func() { done <- server.Serve(t.Context()) }()
	t.Cleanup(func() {
		server.Stop()
		tickettest.Check(t, <-done)
	})
	s := &ticketRPC{site: site, trust: trust, exchanger: exchanger, dir: dir, addr: addr}
	conn := s.dial(t, portalPeer)
	_, err = backoff.Retry(ctx, func() (bool, error) {
		if !rpcclient.Ready(ctx, conn) {
			return false, errors.New("Tickets RPC is not ready")
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)))
	tickettest.Check(t, err)
	s.client = ticketsv1.NewTicketsServiceClient(conn)
	return s
}

func (s *ticketRPC) dial(t *testing.T, peer string) *grpc.ClientConn {
	t.Helper()
	conn, err := rpcclient.ConnectTLS("tickets", rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096},
		rpcclient.Target{Target: s.addr, TimeoutMillis: 3000}, peertest.TLSFiles(s.dir, peer), "server.test")
	tickettest.Check(t, err)
	t.Cleanup(func() { tickettest.Check(t, conn.Close()) })
	return conn
}

func (s *ticketRPC) exchange(t *testing.T, subject string) grpc.CallOption {
	t.Helper()
	raw := s.site.provider.SignAccess(t, map[string]any{"sub": subject, "aud": portalID, "scope": "tickets.reassign"})
	ctx := bearertest.AuthenticatedContext(t, s.trust, identity.Profile{ClientID: s.site.Config.Identity.ClientID, Audience: portalID}, "tickets.reassign", raw)
	creds, err := s.exchanger.Exchange(ctx, "tickets", "tickets.reassign")
	tickettest.Check(t, err)
	return grpc.PerRPCCredentials(creds)
}

func rpcRequest(key, assignee string, revision int64) *ticketsv1.ReassignRequest {
	return &ticketsv1.ReassignRequest{IdempotencyKey: strings.Trim(key, `"`), TicketId: 42, AssigneeId: assignee, ExpectedRevision: revision}
}

func TestReassignmentWithoutExportOrHistoryAccess(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	tickettest.SeedAssignments(t, site.Admin)
	_, err := site.Admin.Exec(t.Context(), `
		REVOKE SELECT ON app.ticket_exports FROM tickets_app;
		REVOKE SELECT (can_export, can_view, can_view_history) ON app.ticket_members FROM tickets_app;
		REVOKE SELECT ON app.ticket_assignment_change FROM tickets_app;
		GRANT SELECT (tenant_id, ticket_id, actor_id, revision, new_assignee_id)
		ON app.ticket_assignment_change TO tickets_app`)
	tickettest.Check(t, err)
	rpc := newTicketRPC(t, site)
	user := rpc.exchange(t, tickettest.U7Subject)
	for _, replayed := range []bool{false, true} {
		got, err := rpc.client.Reassign(t.Context(), rpcRequest(apiKey, tickettest.B, 17), user)
		tickettest.Check(t, err)
		checkRPCChange(t, got, tickettest.B, 18, replayed)
	}
	_, err = site.Admin.Exec(t.Context(), "REVOKE SELECT (new_assignee_id) ON app.ticket_assignment_change FROM tickets_app")
	tickettest.Check(t, err)
	if rpcclient.Ready(t.Context(), rpc.dial(t, portalPeer)) {
		t.Fatal("RPC still ready without permission to verify a replay")
	}
}

func TestTicketDelegation(t *testing.T) {
	site := newAPI(t, tickettest.Start(t))
	tickettest.SeedAssignments(t, site.Admin)
	base, _ := site.Start(t, tickettest.TenantID, true)
	rpc := newTicketRPC(t, site)
	user := rpc.exchange(t, tickettest.U7Subject)
	first := rpcRequest(apiKey, tickettest.B, 17)
	got, err := rpc.client.Reassign(t.Context(), first, user)
	tickettest.Check(t, err)
	checkRPCChange(t, got, tickettest.B, 18, false)
	direct := site.Token(t, tickettest.U7Subject, "direct", "tickets.reassign")
	checkChange(t, apiSend(t, site, apiRequest(t, base+reassignPath, direct, assignB, apiKey), 200, ""), tickettest.B, "18")
	checkChange(t, apiSend(t, site, apiRequest(t, base+reassignPath, direct, assignC, keyC), 200, ""), tickettest.C, "19")
	got, err = rpc.client.Reassign(t.Context(), rpcRequest(keyC, tickettest.C, 18), user)
	tickettest.Check(t, err)
	checkRPCChange(t, got, tickettest.C, 19, true)
	got, err = rpc.client.Reassign(t.Context(), first, user)
	tickettest.Check(t, err)
	checkRPCChange(t, got, tickettest.B, 18, true)
	t.Run("lost reply", func(t *testing.T) {
		rpc.dropReply(t, first, user, func() {
			var revision int64
			tickettest.Check(t, site.Admin.QueryRow(t.Context(), "SELECT revision FROM app.tickets WHERE tenant_id=$1 AND ticket_id=42", tickettest.TenantID).Scan(&revision))
			if revision != 19 {
				t.Fatalf("replay changed revision to %d", revision)
			}
		})
	})
	t.Run("authorize every replay", rpc.checkAuthorization)
	t.Run("recoverable outcomes", rpc.checkOutcomes)
	var receipts, facts, attributed int
	tickettest.Check(t, site.Admin.QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM app.request_receipt),count(*),
		count(*) FILTER (WHERE tenant_id=$1 AND ticket_id=42 AND actor_id=$2 AND
			(revision=18 AND previous_assignee_id=$3 AND new_assignee_id=$4
			  AND intermediary_peer='portal.test' AND intermediary_client_id='portal-api'
			 OR revision=19 AND previous_assignee_id=$4 AND new_assignee_id=$5
			  AND intermediary_peer IS NULL AND intermediary_client_id IS NULL))
		FROM app.ticket_assignment_change`, tickettest.TenantID, tickettest.U7, tickettest.A, tickettest.B, tickettest.C).
		Scan(&receipts, &facts, &attributed))
	if receipts != 2 || facts != 2 || attributed != 2 {
		t.Fatalf("want two decisions with their original authors, got %d receipts, %d facts, %d correctly attributed", receipts, facts, attributed)
	}
}

func (s *ticketRPC) checkAuthorization(t *testing.T) {
	first := rpcRequest(apiKey, tickettest.B, 17)
	user := s.exchange(t, tickettest.U7Subject)
	for _, tc := range []struct {
		peer string
		want codes.Code
	}{
		{"probe.test", codes.PermissionDenied},
		{"other.test", codes.Unauthenticated},
	} {
		got, err := ticketsv1.NewTicketsServiceClient(s.dial(t, tc.peer)).Reassign(t.Context(), first, user)
		if got != nil || status.Code(err) != tc.want {
			t.Fatalf("peer %s: got %v, want %s and no result", tc.peer, err, tc.want)
		}
	}
	reject := func(ctx context.Context, req *ticketsv1.ReassignRequest, want codes.Code, options ...grpc.CallOption) {
		t.Helper()
		got, err := s.client.Reassign(ctx, req, options...)
		if got != nil || status.Code(err) != want {
			t.Fatalf("got %v, want %s and no result", err, want)
		}
	}
	ctx := t.Context()
	reject(ctx, first, codes.PermissionDenied)
	reject(metadata.AppendToOutgoingContext(ctx, "actor-id", tickettest.U7), first, codes.Unauthenticated, user)
	reject(ctx, first, codes.PermissionDenied, s.exchange(t, tickettest.Subject))
	for _, tc := range []struct {
		audience, scope string
		want            codes.Code
	}{
		{"other-rpc", "tickets.reassign", codes.Unauthenticated},
		{rpcAudience, "exports.read", codes.PermissionDenied},
	} {
		raw := s.site.provider.SignAccess(t, map[string]any{
			"sub": tickettest.U7Subject, "aud": tc.audience, "client_id": portalID, "azp": portalID, "scope": tc.scope,
		})
		reject(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+raw), first, tc.want)
	}
	const access = `UPDATE app.ticket_members SET can_reassign=$3 WHERE tenant_id=$1 AND user_id=$2`
	mutateAssignment(t, s.site, access, tickettest.TenantID, tickettest.U7, false)
	reject(ctx, first, codes.PermissionDenied, user)
	reject(ctx, rpcRequest(apiKey, tickettest.C, 18), codes.PermissionDenied, user)
	mutateAssignment(t, s.site, access, tickettest.TenantID, tickettest.U7, true)
	got, err := s.client.Reassign(ctx, first, user)
	tickettest.Check(t, err)
	checkRPCChange(t, got, tickettest.B, 18, true)
}

func (s *ticketRPC) checkOutcomes(t *testing.T) {
	user := s.exchange(t, tickettest.U7Subject)
	badKey := rpcRequest("", tickettest.B, 17)
	if got, err := s.client.Reassign(t.Context(), badKey, user); got != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing key: got %v, want InvalidArgument and no result", err)
	}
	check := func(request *ticketsv1.ReassignRequest, credentials grpc.CallOption, want ticketsv1.ReassignFailure) {
		t.Helper()
		var trailer metadata.MD
		reply, err := s.client.Reassign(t.Context(), request, credentials, grpc.Trailer(&trailer))
		tickettest.Check(t, err)
		if reply.GetFailure() != want || reply.GetChange() != nil || want == ticketsv1.ReassignFailure_REASSIGN_FAILURE_OUTCOME_UNKNOWN && peer.Uncommitted(trailer) {
			t.Fatalf("want %s, got %s, uncommitted=%t", want, reply.GetFailure(), peer.Uncommitted(trailer))
		}
	}
	const unused = "019a0000-0000-7000-8000-000000000003"
	check(rpcRequest(apiKey, tickettest.C, 18), user, ticketsv1.ReassignFailure_REASSIGN_FAILURE_IDEMPOTENCY_PAYLOAD_MISMATCH)
	check(rpcRequest(unused, tickettest.B, 17), user, ticketsv1.ReassignFailure_REASSIGN_FAILURE_VERSION_CONFLICT)
	check(rpcRequest(apiKey, tickettest.B, 17), s.exchange(t, "c"), ticketsv1.ReassignFailure_REASSIGN_FAILURE_VERSION_CONFLICT)
	check(rpcRequest(unused, tickettest.C, 19), user, ticketsv1.ReassignFailure_REASSIGN_FAILURE_ASSIGNEE_UNCHANGED)
	legacy := rpcRequest(unused, tickettest.B, 1)
	legacy.TicketId = 1
	check(legacy, user, ticketsv1.ReassignFailure_REASSIGN_FAILURE_UNASSIGNED)
	mutateAssignment(t, s.site, "UPDATE app.request_receipt SET response_version=2")
	check(rpcRequest(apiKey, tickettest.B, 17), user, ticketsv1.ReassignFailure_REASSIGN_FAILURE_OUTCOME_UNKNOWN)
}

func checkRPCChange(t *testing.T, reply *ticketsv1.ReassignResponse, assignee string, revision int64, replayed bool) {
	t.Helper()
	change := reply.GetChange()
	if change.GetTicketId() != 42 || change.GetAssigneeId() != assignee || change.GetRevision() != revision || change.GetReplayed() != replayed {
		t.Fatalf("unexpected change for revision %d, replay=%t, failure=%s", revision, replayed, reply.GetFailure())
	}
}
