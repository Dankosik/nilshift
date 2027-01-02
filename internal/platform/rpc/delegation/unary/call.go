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
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/rpc/peer"
	"example.com/backend/internal/platform/rpc/peer/rpcclient"
	"example.com/backend/internal/platform/service/budget"
)

// Method is a generated unary gRPC client method expression such as
// pb.ServiceClient.CreateItem.
type Method[C, Q, R any] = func(C, context.Context, *Q, ...grpc.CallOption) (*R, error)

// Operation identifies whether a delegated unary RPC is a read or a write.
type Operation string

const (
	// OperationRead identifies a read-only delegated RPC.
	OperationRead Operation = "read"
	// OperationWrite identifies a state-mutating delegated RPC.
	OperationWrite Operation = "write"
)

// Stage identifies the step of a delegated unary RPC where a failure occurred.
type Stage string

const (
	// StageExchange indicates failure while exchanging the caller's token.
	StageExchange Stage = "exchange"
	// StageBeforeInvoke indicates a local refusal before the RPC reached the transport.
	StageBeforeInvoke Stage = "before_invoke"
	// StageRPC indicates an error returned after dispatching the RPC.
	StageRPC Stage = "rpc"
	// StageInvalidReply indicates the owner returned a nil or invalid response.
	StageInvalidReply Stage = "invalid_reply"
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
	// Stage identifies the pipeline step where failure occurred.
	Stage Stage
	// Kind identifies whether the operation was a read or a write.
	Kind Operation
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
	if f == nil {
		return "<nil>"
	}
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}

// Unwrap returns the underlying exchange, context, or scrubbed gRPC status
// error.
func (f *CallError) Unwrap() error {
	if f == nil {
		return nil
	}
	return f.cause
}

func (f *CallError) evidence() string {
	switch {
	case f.Stage == StageExchange || f.Stage == StageBeforeInvoke:
		return "local"
	case f.OwnerConfirmedUncommitted:
		return "owner"
	default:
		return "none"
	}
}

func (f *CallError) noWriteCommitted() bool {
	return f.Kind == OperationRead || f.Stage == StageBeforeInvoke || f.OwnerConfirmedUncommitted
}

func (t *Target[C]) subjectExpired(ctx context.Context) bool {
	subject, ok := identity.Caller(ctx)
	return ok && t.exchanger.Expired(subject)
}

func (t *Target[C]) reportFailure(ctx context.Context, f *CallError) {
	fields := make([]slog.Attr, 0, 7)
	attrs := make([]attribute.KeyValue, 0, 7)
	add := func(key, value string) {
		fields = append(fields, slog.String(key, value))
		attrs = append(attrs, attribute.String(key, value))
	}
	add("stage", string(f.Stage))
	add("kind", string(f.Kind))
	add("evidence", f.evidence())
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
}

// Read exchanges the caller's subject token for scopes, invokes a read-only
// unary RPC on target with cleared outgoing metadata and per-RPC credentials,
// and validates the non-nil response using valid. Any failure returns a
// [*CallError].
func Read[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke Method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, OperationRead)
}

// Write executes a delegated write unary RPC like [Read], additionally
// requiring at least MinWriteBudget remaining before and after token exchange,
// rejecting Protobuf requests larger than Caller.MaxBytes prior to dispatch,
// and recording [CallError.OwnerConfirmedUncommitted] from response trailers.
func Write[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke Method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, OperationWrite)
}

func call[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke Method[C, Q, R], req *Q, valid func(*R) bool, kind Operation) (*R, error) {
	reply, failure := executeCall(ctx, target, scopes, invoke, req, valid, kind)
	if failure != nil {
		failure.Kind = kind
		target.reportFailure(ctx, failure)
		return nil, failure
	}
	return reply, nil
}

func executeCall[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke Method[C, Q, R], req *Q, valid func(*R) bool, kind Operation) (*R, *CallError) {
	if !target.Valid() || invoke == nil || valid == nil {
		return nil, &CallError{Stage: StageBeforeInvoke, cause: identity.ErrConfig}
	}
	stageCtx, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()

	if failure := target.checkWriteBudget(stageCtx, kind, beforeExchange); failure != nil {
		return nil, failure
	}
	creds, err := target.exchanger.Exchange(stageCtx, scopes...)
	if err != nil {
		return nil, &CallError{
			Stage:   StageExchange,
			Expired: errors.Is(err, identity.ErrExpired),
			cause:   err,
		}
	}
	if failure := target.validateBeforeInvoke(stageCtx, kind, creds, req); failure != nil {
		return nil, failure
	}

	outgoing := metadata.NewOutgoingContext(stageCtx, nil)
	var trailer metadata.MD
	reply, err := invoke(target.client, outgoing, req, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
	if err != nil {
		return nil, target.classifyRPCError(stageCtx, creds, trailer, err)
	}
	if reply == nil || !valid(reply) {
		return nil, &CallError{Stage: StageInvalidReply, cause: errors.New("invalid owner reply")}
	}
	return reply, nil
}

func (t *Target[C]) validateBeforeInvoke(ctx context.Context, kind Operation, creds delegation.Credentials, req any) *CallError {
	if t.exchanger.Expired(creds.Access) {
		return &CallError{
			Stage:          StageBeforeInvoke,
			Expired:        true,
			subjectExpired: t.subjectExpired(ctx),
			cause:          status.Error(codes.Unauthenticated, "expired"),
		}
	}
	if err := ctx.Err(); err != nil {
		return &CallError{Stage: StageBeforeInvoke, cause: status.FromContextError(err).Err()}
	}
	if msg, ok := req.(proto.Message); kind == OperationWrite && ok && proto.Size(msg) > t.maxBytes {
		return &CallError{Stage: StageBeforeInvoke, cause: status.Error(codes.ResourceExhausted, "request too large")}
	}
	return t.checkWriteBudget(ctx, kind, afterExchange)
}

func (t *Target[C]) classifyRPCError(ctx context.Context, creds delegation.Credentials, trailer metadata.MD, err error) *CallError {
	dispatchStage := StageRPC
	if rpcclient.StoppedBeforeDispatch(err) {
		dispatchStage = StageBeforeInvoke
	}
	st, hasStatus := status.FromError(err)
	code := st.Code()
	expired := t.exchanger.Expired(creds.Access)
	return &CallError{
		Stage:                     dispatchStage,
		OwnerConfirmedUncommitted: peer.Uncommitted(trailer),
		Expired:                   expired,
		subjectExpired:            expired && t.subjectExpired(ctx),
		cause:                     status.Error(code, code.String()),
		syntheticStatus:           !hasStatus,
	}
}

func (t *Target[C]) checkWriteBudget(ctx context.Context, kind Operation, check ownerBudgetCheck) *CallError {
	end, ok := ctx.Deadline()
	if !ok || kind != OperationWrite || t.minWriteBudget <= 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return &CallError{Stage: StageBeforeInvoke, cause: status.FromContextError(err).Err()}
	}
	remaining := time.Until(end)
	if remaining > t.minWriteBudget {
		return nil
	}
	failure := &CallError{
		Stage: StageBeforeInvoke,
		cause: status.Error(codes.DeadlineExceeded, "deadline exceeded"),
	}
	if remaining > 0 {
		failure.insufficientOwnerBudget = check
	}
	return failure
}
