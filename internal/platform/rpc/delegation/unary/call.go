package unary

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service/budget"
)

type operation string

const (
	readOperation  operation = "read"
	writeOperation operation = "write"
)

type stage string

const (
	exchange       stage = "exchange"
	beforeDispatch stage = "before_invoke"
	rpc            stage = "rpc"
	invalidReply   stage = "invalid_reply"
)

type ownerBudgetCheck string

const (
	beforeExchange ownerBudgetCheck = "before_exchange"
	afterExchange  ownerBudgetCheck = "after_exchange"
)

// CallError records where a delegated [Read] or [Write] failed and whether the
// owner confirmed the write was not committed, allowing callers and HTTP
// problem mappers to separate safe retries from ambiguous write outcomes.
type CallError struct {
	// Stage identifies the pipeline step where failure occurred
	// ("exchange", "before_invoke", "rpc", or "invalid_reply").
	Stage stage
	// Kind identifies whether the operation was a "read" or "write".
	Kind operation
	// OwnerConfirmedUncommitted is true when the peer's response trailer
	// explicitly proved the write failed before committing.
	OwnerConfirmedUncommitted bool
	// Expired indicates that the subject or exchanged token expired before or
	// during the call.
	Expired                 bool
	subjectExpired          bool
	cause                   error
	syntheticStatus         bool
	insufficientOwnerBudget ownerBudgetCheck
}

// Error formats the failure kind, stage, and underlying cause.
func (f *CallError) Error() string {
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}

// Unwrap returns the underlying exchange, context, or scrubbed gRPC status
// error.
func (f *CallError) Unwrap() error { return f.cause }

func (t *Target[C]) reportFailure(ctx context.Context, f *CallError) error {
	if f.Expired && f.Stage != exchange {
		subject, ok := identity.Caller(ctx)
		f.subjectExpired = ok && t.exchanger.Expired(subject)
	}
	evidence := "none"
	if f.Stage == exchange || f.Stage == beforeDispatch {
		evidence = "local"
	} else if f.OwnerConfirmedUncommitted {
		evidence = "owner"
	}
	var fields []slog.Attr
	var attrs []attribute.KeyValue
	add := func(key, value string) {
		fields = append(fields, slog.String(key, value))
		attrs = append(attrs, attribute.String(key, value))
	}
	add("stage", string(f.Stage))
	add("kind", string(f.Kind))
	add("evidence", evidence)
	if t.Valid() {
		add("target", t.exchanger.Name())
	}
	if st, ok := status.FromError(f.cause); ok && !f.syntheticStatus {
		add("grpc_code", st.Code().String())
	}
	if f.insufficientOwnerBudget != "" {
		add("reason", "insufficient_owner_budget")
		add("budget_check", string(f.insufficientOwnerBudget))
	}
	slog.LogAttrs(ctx, slog.LevelWarn, "delegated RPC failure", fields...)
	trace.SpanFromContext(ctx).AddEvent("delegated RPC failure", trace.WithAttributes(attrs...))
	return f
}

type method[C, Q, R any] = func(C, context.Context, *Q, ...grpc.CallOption) (*R, error)

// Read exchanges the caller's subject token for scopes, invokes a read-only
// unary RPC on target with cleared outgoing metadata and per-RPC credentials,
// and validates the non-nil response using valid. Any failure returns a
// [*CallError].
func Read[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, readOperation)
}

// Write executes a delegated write unary RPC like [Read], additionally
// requiring at least MinWriteBudget remaining before and after token exchange,
// rejecting Protobuf requests larger than Caller.MaxBytes prior to dispatch,
// and recording [CallError.OwnerConfirmedUncommitted] from response trailers.
func Write[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, writeOperation)
}

func call[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool, kind operation) (*R, error) {
	if !target.Valid() || invoke == nil || valid == nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: beforeDispatch, cause: identity.ErrConfig})
	}
	stageCtx, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()

	if failure := target.checkWriteBudget(stageCtx, kind, beforeExchange); failure != nil {
		return nil, target.reportFailure(ctx, failure)
	}
	ex := target.exchanger
	creds, err := ex.Exchange(stageCtx, scopes...)
	if err != nil {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: exchange, Expired: errors.Is(err, identity.ErrExpired), cause: err,
		})
	}

	if ex.Expired(creds.Access) {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: beforeDispatch, Expired: true, cause: status.Error(codes.Unauthenticated, "expired"),
		})
	}
	if err := stageCtx.Err(); err != nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: beforeDispatch, cause: status.FromContextError(err).Err()})
	}
	if msg, ok := any(req).(proto.Message); kind == writeOperation && ok && proto.Size(msg) > target.maxBytes {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: beforeDispatch, cause: status.Error(codes.ResourceExhausted, "request too large"),
		})
	}
	if failure := target.checkWriteBudget(stageCtx, kind, afterExchange); failure != nil {
		return nil, target.reportFailure(ctx, failure)
	}

	outgoing := metadata.NewOutgoingContext(stageCtx, nil)
	var trailer metadata.MD
	reply, err := invoke(target.client, outgoing, req, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
	if err != nil {
		dispatchStage := rpc
		if rpcclient.StoppedBeforeDispatch(err) {
			dispatchStage = beforeDispatch
		}
		st, hasStatus := status.FromError(err)
		code := st.Code()
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: dispatchStage,
			OwnerConfirmedUncommitted: peer.Uncommitted(trailer),
			Expired:                   ex.Expired(creds.Access),
			cause:                     status.Error(code, code.String()),
			syntheticStatus:           !hasStatus,
		})
	}
	if reply == nil || !valid(reply) {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: invalidReply, cause: errors.New("invalid owner reply")})
	}
	return reply, nil
}

func (t *Target[C]) checkWriteBudget(ctx context.Context, kind operation, check ownerBudgetCheck) *CallError {
	end, ok := ctx.Deadline()
	if !ok || kind != writeOperation || t.minWriteBudget <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return &CallError{Kind: kind, Stage: beforeDispatch, cause: status.FromContextError(err).Err()}
	}
	remaining := time.Until(end)
	if remaining > t.minWriteBudget {
		return nil
	}
	failure := &CallError{
		Kind: kind, Stage: beforeDispatch, cause: status.Error(codes.DeadlineExceeded, "deadline exceeded"),
	}
	if remaining > 0 {
		failure.insufficientOwnerBudget = check
	}
	return failure
}
