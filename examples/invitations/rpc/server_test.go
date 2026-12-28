package invitationsrpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peerapi/servicetest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type errorInjectServer struct {
	invitationsv1.UnimplementedInvitationsServiceServer
	mu  sync.Mutex
	err error
}

func (s *errorInjectServer) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *errorInjectServer) CreateInvitation(ctx context.Context, _ *invitationsv1.CreateInvitationRequest) (*invitationsv1.CreateInvitationResponse, error) {
	s.mu.Lock()
	err := s.err
	s.mu.Unlock()
	return nil, rpcError(ctx, err)
}

func TestRPCErrorSourceAccessObservation(t *testing.T) {
	prevLog := slog.Default()
	slog.SetDefault(service.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prevLog) })

	stub := &errorInjectServer{}
	clients := servicetest.Start(t, peer.ServiceAccess{
		"writer.test": {invitationsv1.InvitationsService_CreateInvitation_FullMethodName},
		"reader.test": {invitationsv1.InvitationsService_GetInvitation_FullMethodName},
		"probe.test":  {},
	}, func(g *grpc.Server) {
		invitationsv1.RegisterInvitationsServiceServer(g, stub)
	})
	for _, name := range []string{"reader.test", "probe.test"} {
		client := invitationsv1.NewInvitationsServiceClient(clients[name])
		if _, err := client.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("create as %s: %v", name, err)
		}
	}
	client := invitationsv1.NewInvitationsServiceClient(clients["writer.test"])

	for _, tc := range []struct {
		name        string
		err         error
		wantCode    codes.Code
		wantReason  string
		uncommitted bool
	}{
		{"source_timeout", svc.ErrSourceTimeout, codes.DeadlineExceeded, "source_timeout", true},
		{"source_unavailable", svc.ErrSourceUnavailable, codes.Unavailable, "source_unavailable", true},
		{"dependency_timeout", svc.ErrDependencyTimeout, codes.DeadlineExceeded, "", true},
		{"dependency_unavailable", svc.ErrDependencyUnavailable, codes.Unavailable, "", true},
		{"missing_mail_target", postgres.ErrTarget, codes.Unavailable, "", true},
		{"commit_aborted", postgres.ErrCommitAborted, codes.Unavailable, "", true},
		{"commit_aborted_deadline", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, "", true},
		{"unconfirmed_deadline", errors.Join(postgres.ErrCommitUnknown, svc.ErrSourceTimeout), codes.Internal, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			stub.setErr(tc.err)
			var trailer metadata.MD
			_, err := client.CreateInvitation(t.Context(), &invitationsv1.CreateInvitationRequest{}, grpc.Trailer(&trailer))
			if status.Code(err) != tc.wantCode || peer.Uncommitted(trailer) != tc.uncommitted {
				t.Fatalf("CreateInvitation = (%v, trailer=%v), want code=%s uncommitted=%t", err, trailer, tc.wantCode, tc.uncommitted)
			}
			byName := oteltest.CollectMetrics(t, reader)
			if tc.wantReason == "" {
				if _, ok := byName["auth_source_errors_total"]; ok {
					t.Fatalf("unexpected auth_source_errors_total recorded for %s", tc.name)
				}
				return
			}
			var count int64
			for _, dp := range oteltest.IntSumPoints(t, byName, "auth_source_errors_total") {
				if reason, ok := dp.Attributes.Value(attribute.Key("access.reason")); ok && reason.AsString() == tc.wantReason {
					count += dp.Value
				}
			}
			if count != 1 {
				t.Fatalf("auth_source_errors_total{access.reason=%s} = %d, want 1", tc.wantReason, count)
			}
		})
	}
}

type trailerStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *trailerStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestReadAuthorizationDoesNotAssertRollback(t *testing.T) {
	var nilHandler *Handler
	createStream := new(trailerStream)
	if _, err := nilHandler.CreateInvitation(grpc.NewContextWithServerTransportStream(t.Context(), createStream), &invitationsv1.CreateInvitationRequest{}); status.Code(err) != codes.Unavailable || !peer.Uncommitted(createStream.trailer) {
		t.Fatalf("nil handler create = (%v, trailer=%v), want Unavailable with uncommitted trailer", err, createStream.trailer)
	}
	getStream := new(trailerStream)
	if _, err := nilHandler.GetInvitation(grpc.NewContextWithServerTransportStream(t.Context(), getStream), &invitationsv1.GetInvitationRequest{}); status.Code(err) != codes.Unavailable || len(getStream.trailer) != 0 {
		t.Fatalf("nil handler get = (%v, trailer=%v), want Unavailable without trailer", err, getStream.trailer)
	}
}
