package unary

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/web"
)

type Stage string

const (
	Exchange       Stage = "exchange"
	BeforeDispatch Stage = "before_invoke"
	RPC            Stage = "rpc"
)

type ownerBudgetCheck string

const (
	beforeExchange ownerBudgetCheck = "before_exchange"
	afterExchange  ownerBudgetCheck = "after_exchange"
)

type CallError struct {
	Stage                     Stage
	Kind                      delegation.RPCOperation
	OwnerConfirmedUncommitted bool
	Expired                   bool
	cause                     error
	syntheticStatus           bool
	insufficientOwnerBudget   ownerBudgetCheck
}

func (f *CallError) Error() string {
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}
func (f *CallError) Unwrap() error { return f.cause }

func RPCStageCode(ctx context.Context, err error) codes.Code {
	failure, ok := errors.AsType[*CallError](err)
	if !ok || failure.Stage != RPC || errors.Is(ctx.Err(), context.Canceled) {
		return codes.Unknown
	}
	return status.Code(err)
}

func (t *Target[C]) reportFailure(ctx context.Context, f *CallError) error {
	evidence := "none"
	if f.Stage != RPC {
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
		add("target", t.name)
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

func Read[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q) (*R, error) {
	return call(ctx, target, scopes, invoke, req, delegation.ReadOperation)
}

func Write[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q) (*R, error) {
	return call(ctx, target, scopes, invoke, req, delegation.WriteOperation)
}

func call[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, kind delegation.RPCOperation) (*R, error) {
	if !target.Valid() || invoke == nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: BeforeDispatch, cause: identity.ErrConfig})
	}
	stage, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()
	checkWriteBudget := func(check ownerBudgetCheck) error {
		end, ok := stage.Deadline()
		if !ok || kind != delegation.WriteOperation || target.minWriteBudget <= 0 {
			return nil
		}
		remaining := time.Until(end)
		if remaining <= target.minWriteBudget {
			failure := &CallError{
				Kind: kind, Stage: BeforeDispatch, cause: status.Error(codes.DeadlineExceeded, "deadline exceeded"),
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
	creds, err := ex.Exchange(stage, target.name, scopes...)
	if err != nil {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: Exchange, Expired: errors.Is(err, identity.ErrExpired), cause: err,
		})
	}
	outgoing := metadata.NewOutgoingContext(stage, nil)
	if ex.Expired(creds.Access) {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: BeforeDispatch, Expired: true, cause: status.Error(codes.Unauthenticated, "expired"),
		})
	}
	if err := stage.Err(); err != nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: BeforeDispatch, cause: status.FromContextError(err).Err()})
	}
	if err := checkWriteBudget(afterExchange); err != nil {
		return nil, err
	}
	var trailer metadata.MD
	reply, err := invoke(target.client, outgoing, req, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
	if err == nil {
		return reply, nil
	}
	at := RPC
	if rpcclient.StoppedBeforeDispatch(err) {
		at = BeforeDispatch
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

func WriteProblem(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	f, ok := errors.AsType[*CallError](err)
	if !ok || errors.Is(err, identity.ErrConfig) {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	if f.Stage == Exchange {
		delegation.WriteExchangeProblem(w, r, f)
		return
	}
	delegation.WriteRPCProblem(w, r, f, f.Kind, delegation.RPCEvidence{
		BeforeDispatch:            f.Stage == BeforeDispatch,
		Expired:                   f.Expired,
		OwnerConfirmedUncommitted: f.OwnerConfirmedUncommitted,
	})
}
