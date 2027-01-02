package pgrpc_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/pgrpc"
	"example.com/backend/internal/platform/service"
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
		{"required_effect", command.Required(errors.New("private queue failure")), codes.Unavailable, "dependency_unavailable", true},
		{"required_canceled", command.Required(context.Canceled), codes.Unavailable, "dependency_unavailable", true},
		{"required_timeout", command.Required(context.DeadlineExceeded), codes.DeadlineExceeded, "timeout", true},
		{"required_unknown", command.Required(postgres.ErrCommitUnknown), codes.Internal, "outcome_unknown", false},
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
			err := pgrpc.Errors{}.TransactionError(ctx, tc.err, nil)
			st := status.Convert(err)
			var want []string
			if tc.uncommitted {
				want = []string{"uncommitted"}
			}
			got := stream.trailer.Get("write-outcome")
			if st.Code() != tc.code || st.Message() != tc.msg || !slices.Equal(got, want) {
				t.Fatalf("got (%s, %q) write-outcome=%q, want (%s, %q) write-outcome=%q", st.Code(), st.Message(), got, tc.code, tc.msg, want)
			}
		})
	}
}

func TestOwnerDeadlinePreservesTransactionEvidence(t *testing.T) {
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	addr := lis.Addr().String()
	cfg := service.LocalConfig{Profile: "local", ListenOn: addr, TimeoutMillis: 250, MaxBytes: 4096, MaxConcurrent: 2}
	server, err := peer.NewServer(cfg, func(*grpc.Server) {}, peer.WithUnaryInterceptors(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			<-ctx.Done()
			check, _ := req.(*health.HealthCheckRequest)
			cause, wantCalls := postgres.ErrCommitAborted, 1
			switch check.GetService() {
			case "unknown":
				cause = errors.Join(postgres.ErrCommitUnknown, idempotency.ErrMismatch)
				wantCalls = 0
			case "mismatch":
				cause = idempotency.ErrMismatch
			}
			calls := 0
			err := pgrpc.Errors{}.TransactionError(ctx, cause, func(err error) error {
				calls++
				if errors.Is(err, idempotency.ErrMismatch) {
					return status.Error(codes.FailedPrecondition, "mismatch")
				}
				return nil
			})
			if calls != wantCalls {
				t.Errorf("%s: rejection translator called %d times", check.GetService(), calls)
			}
			return nil, err
		}))
	if err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.ServeOn(run, lis) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, tc := range []struct {
		name    string
		code    codes.Code
		aborted bool
	}{
		{"aborted", codes.DeadlineExceeded, true},
		{"unknown", codes.Internal, false},
		{"mismatch", codes.FailedPrecondition, false},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		var trailer metadata.MD
		_, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: tc.name}, grpc.Trailer(&trailer))
		if ctx.Err() != nil || status.Code(err) != tc.code || peer.Uncommitted(trailer) != tc.aborted || !tc.aborted && len(trailer.Get("write-outcome")) != 0 {
			t.Errorf("%s: %v, trailer=%v, caller=%v", tc.name, err, trailer, ctx.Err())
		}
		cancel()
	}
}

func TestRPCErrorCanceledCallerBeforeCommit(t *testing.T) {
	stream := new(commitStream)
	ctx, cancel := context.WithCancel(grpc.NewContextWithServerTransportStream(t.Context(), stream))
	cancel()
	err := pgrpc.Errors{}.TransactionError(ctx, errors.Join(postgres.ErrCommitAborted, context.Canceled), nil)
	if status.Code(err) != codes.Canceled || peer.Uncommitted(stream.trailer) {
		t.Fatalf("caller cancellation got %v trailer=%v, want Canceled without uncommitted trailer", err, stream.trailer)
	}
	err = pgrpc.Errors{}.TransactionError(ctx, errors.Join(postgres.ErrCommitUnknown, context.Canceled), nil)
	if status.Code(err) != codes.Internal || peer.Uncommitted(stream.trailer) {
		t.Fatalf("lost confirmation got %v trailer=%v", err, stream.trailer)
	}
}
