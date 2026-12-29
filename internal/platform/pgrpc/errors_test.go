package pgrpc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/pgrpc"
	"example.com/backend/internal/platform/postgres"
)

type commitStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *commitStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

func TestReadFailureDoesNotAssertRollback(t *testing.T) {
	stream := new(commitStream)
	ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
	if err := (pgrpc.Errors{}).ReadError(ctx, nil); err != nil || len(stream.trailer) != 0 {
		t.Fatalf("nil read error = %v, trailer=%v", err, stream.trailer)
	}
	err := pgrpc.Errors{}.ReadError(ctx, postgres.ErrAcquireTimeout)
	if status.Code(err) != codes.Unavailable || len(stream.trailer) != 0 {
		t.Fatalf("read failure = %v, trailer=%v", err, stream.trailer)
	}

	canceledStream := new(commitStream)
	canceledCtx, cancel := context.WithCancel(grpc.NewContextWithServerTransportStream(t.Context(), canceledStream))
	cancel()
	err = pgrpc.Errors{}.ReadError(canceledCtx, postgres.ErrAcquireTimeout)
	if status.Code(err) != codes.Canceled || len(canceledStream.trailer) != 0 {
		t.Fatalf("canceled read = %v, trailer=%v", err, canceledStream.trailer)
	}

	expiredStream := new(commitStream)
	expiredCtx, expire := context.WithDeadline(grpc.NewContextWithServerTransportStream(t.Context(), expiredStream), time.Now().Add(-time.Second))
	defer expire()
	err = pgrpc.Errors{}.ReadError(expiredCtx, postgres.ErrAcquireTimeout)
	if status.Code(err) != codes.DeadlineExceeded || len(expiredStream.trailer) != 0 {
		t.Fatalf("expired read = %v, trailer=%v", err, expiredStream.trailer)
	}
}

func TestRPCErrorCommitClassification(t *testing.T) {
	for _, tc := range []struct {
		name        string
		err         error
		code        codes.Code
		msg         string
		uncommitted bool
	}{
		{"commit_unknown", postgres.ErrCommitUnknown, codes.Internal, "outcome_unknown", false},
		{"commit_unknown_deadline", errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), codes.Internal, "outcome_unknown", false},
		{"unresolved_receipt", errors.Join(idempotency.ErrUnresolved, context.DeadlineExceeded), codes.Internal, "outcome_unknown", false},
		{"unclassified_error", errors.New("unexpected downstream error"), codes.Internal, "internal", true},
		{"unclassified_pg_error", &pgconn.PgError{Code: pgerrcode.CheckViolation}, codes.Internal, "internal", true},
		{"canceled_live", context.Canceled, codes.Canceled, "canceled", true},
		{"commit_aborted", postgres.ErrCommitAborted, codes.Unavailable, "dependency_unavailable", true},
		{"commit_aborted_rollback", errors.Join(postgres.ErrCommitAborted, pgx.ErrTxCommitRollback), codes.Unavailable, "dependency_unavailable", true},
		{"canceled_before_commit", errors.Join(postgres.ErrCommitAborted, context.Canceled), codes.Unavailable, "dependency_unavailable", true},
		{"deadline_before_commit", errors.Join(postgres.ErrCommitAborted, context.DeadlineExceeded), codes.DeadlineExceeded, "timeout", true},
		{"pg_query_canceled", &pgconn.PgError{Code: pgerrcode.QueryCanceled}, codes.DeadlineExceeded, "timeout", true},
		{"acquire_timeout", postgres.ErrAcquireTimeout, codes.Unavailable, "dependency_unavailable", true},
		{"target_error", postgres.ErrTarget, codes.Unavailable, "dependency_unavailable", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := new(commitStream)
			ctx := grpc.NewContextWithServerTransportStream(t.Context(), stream)
			err := pgrpc.Errors{}.TransactionError(ctx, tc.err)
			st := status.Convert(err)
			if st.Code() != tc.code || st.Message() != tc.msg || peer.Uncommitted(stream.trailer) != tc.uncommitted {
				t.Fatalf("got (%s, %q) trailer=%v, want (%s, %q) uncommitted=%t", st.Code(), st.Message(), stream.trailer, tc.code, tc.msg, tc.uncommitted)
			}
		})
	}
}

func TestRPCErrorCanceledCallerBeforeCommit(t *testing.T) {
	stream := new(commitStream)
	ctx, cancel := context.WithCancel(grpc.NewContextWithServerTransportStream(t.Context(), stream))
	cancel()
	err := pgrpc.Errors{}.TransactionError(ctx, errors.Join(postgres.ErrCommitAborted, context.Canceled))
	if status.Code(err) != codes.Canceled || peer.Uncommitted(stream.trailer) {
		t.Fatalf("caller cancellation got %v trailer=%v, want Canceled without uncommitted trailer", err, stream.trailer)
	}
	err = pgrpc.Errors{}.TransactionError(ctx, errors.Join(postgres.ErrCommitUnknown, context.Canceled))
	if status.Code(err) != codes.Internal || peer.Uncommitted(stream.trailer) {
		t.Fatalf("lost confirmation got %v trailer=%v", err, stream.trailer)
	}
}

type expiredCommitOwner struct {
	healthpb.UnimplementedHealthServer
}

func (expiredCommitOwner) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	owner, cancel := context.WithDeadline(ctx, time.Time{})
	defer cancel()
	var err error
	switch req.GetService() {
	case "confirmed":
		err = errors.Join(postgres.ErrCommitAborted, owner.Err())
	case "unknown":
		err = errors.Join(postgres.ErrCommitUnknown, postgres.ErrCommitAborted, owner.Err())
	default:
		err = owner.Err()
	}
	return nil, pgrpc.Errors{}.TransactionError(owner, err)
}

func TestRPCErrorOwnerDeadlineOnLiveCall(t *testing.T) {
	addr := peertest.StartServer(t, func(g *grpc.Server) {
		healthpb.RegisterHealthServer(g, expiredCommitOwner{})
	})
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := healthpb.NewHealthClient(conn)
	for _, tc := range []struct {
		name        string
		code        codes.Code
		uncommitted bool
	}{
		{"confirmed", codes.DeadlineExceeded, true},
		{"unknown", codes.Internal, false},
		{"unconfirmed", codes.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var trailer metadata.MD
			_, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: tc.name},
				grpc.WaitForReady(true), grpc.Trailer(&trailer))
			if status.Code(err) != tc.code || peer.Uncommitted(trailer) != tc.uncommitted || ctx.Err() != nil {
				t.Fatalf("got %v, trailer=%v, caller error=%v, want %s and uncommitted=%t",
					err, trailer, ctx.Err(), tc.code, tc.uncommitted)
			}
		})
	}
}
