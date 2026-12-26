//go:build integration

package integration_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/tickets/rpc/gen/ticketsv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/tests/fixtures/tickettest"
)

type replyBarrier struct {
	headers, done chan struct{}
}

func (replyBarrier) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (replyBarrier) HandleConn(context.Context, stats.ConnStats)                       {}
func (replyBarrier) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }

func (b replyBarrier) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.InHeader); ok {
		close(b.headers)
		<-b.done
	}
}

func (s *ticketRPC) dropReply(t *testing.T, req *ticketsv1.ReassignRequest, user grpc.CallOption, observe func()) {
	t.Helper()
	tls, err := peertest.TLSFiles(s.dir, portalPeer).ClientCredentials("server.test")
	tickettest.Check(t, err)
	barrier := replyBarrier{headers: make(chan struct{}), done: make(chan struct{})}
	conn, err := grpc.NewClient("passthrough:///"+s.addr, grpc.WithTransportCredentials(tls),
		grpc.WithAuthority("server.test"), grpc.WithDisableRetry(), grpc.WithStatsHandler(barrier))
	tickettest.Check(t, err)
	defer func() { tickettest.Check(t, conn.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	var trailer metadata.MD
	var response *ticketsv1.ReassignResponse
	wg.Go(func() {
		defer close(barrier.done)
		response, err = ticketsv1.NewTicketsServiceClient(conn).Reassign(ctx, req, user, grpc.Trailer(&trailer))
	})
	select {
	case <-barrier.headers:
		observe()
	case <-barrier.done:
		t.Fatalf("RPC finished before delivery was held: %v", err)
	case <-ctx.Done():
		t.Fatal("no RPC response headers before the deadline")
	}
	cancel()
	wg.Wait()
	if response != nil || status.Code(err) != codes.Canceled || peer.Uncommitted(trailer) {
		t.Fatalf("want canceled delivery without a decision, got %v, uncommitted=%t", err, peer.Uncommitted(trailer))
	}
}
