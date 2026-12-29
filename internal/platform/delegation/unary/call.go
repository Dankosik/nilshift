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

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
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

type CallError struct {
	Stage                     stage
	Kind                      operation
	OwnerConfirmedUncommitted bool
	Expired                   bool
	subjectExpired            bool
	cause                     error
	syntheticStatus           bool
	insufficientOwnerBudget   ownerBudgetCheck
}

func (f *CallError) Error() string {
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}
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

func Read[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, readOperation)
}

func Write[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool) (*R, error) {
	return call(ctx, target, scopes, invoke, req, valid, writeOperation)
}

func call[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, valid func(*R) bool, kind operation) (*R, error) {
	if !target.Valid() || invoke == nil || valid == nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: beforeDispatch, cause: identity.ErrConfig})
	}
	stage, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()
	checkWriteBudget := func(check ownerBudgetCheck) error {
		end, ok := stage.Deadline()
		if !ok || kind != writeOperation || target.minWriteBudget <= 0 {
			return nil
		}
		if err := stage.Err(); err != nil {
			return target.reportFailure(ctx, &CallError{Kind: kind, Stage: beforeDispatch, cause: status.FromContextError(err).Err()})
		}
		remaining := time.Until(end)
		if remaining <= target.minWriteBudget {
			failure := &CallError{
				Kind: kind, Stage: beforeDispatch, cause: status.Error(codes.DeadlineExceeded, "deadline exceeded"),
			}
			if remaining > 0 {
				failure.insufficientOwnerBudget = check
			}
			return target.reportFailure(ctx, failure)
		}
		return nil
	}
	if err := checkWriteBudget(beforeExchange); err != nil {
		return nil, err
	}
	ex := target.exchanger
	creds, err := ex.Exchange(stage, scopes...)
	if err != nil {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: exchange, Expired: errors.Is(err, identity.ErrExpired), cause: err,
		})
	}
	outgoing := metadata.NewOutgoingContext(stage, nil)
	if ex.Expired(creds.Access) {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: beforeDispatch, Expired: true, cause: status.Error(codes.Unauthenticated, "expired"),
		})
	}
	if err := stage.Err(); err != nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: beforeDispatch, cause: status.FromContextError(err).Err()})
	}
	if msg, ok := any(req).(proto.Message); kind == writeOperation && ok && proto.Size(msg) > target.maxBytes {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: beforeDispatch, cause: status.Error(codes.ResourceExhausted, "request too large"),
		})
	}
	if err := checkWriteBudget(afterExchange); err != nil {
		return nil, err
	}
	var trailer metadata.MD
	reply, err := invoke(target.client, outgoing, req, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
	if err == nil {
		if reply == nil || !valid(reply) {
			return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: invalidReply, cause: errors.New("invalid owner reply")})
		}
		return reply, nil
	}
	at := rpc
	if rpcclient.StoppedBeforeDispatch(err) {
		at = beforeDispatch
	}
	st, hasStatus := status.FromError(err)
	code := st.Code()
	return nil, target.reportFailure(ctx, &CallError{
		Kind: kind, Stage: at,
		OwnerConfirmedUncommitted: peer.Uncommitted(trailer),
		Expired:                   ex.Expired(creds.Access),
		cause:                     status.Error(code, code.String()),
		syntheticStatus:           !hasStatus,
	})
}
