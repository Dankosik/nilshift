package unary

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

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

type (
	Stage string
	Kind  string
)

const (
	Exchange       Stage = "exchange"
	BeforeInvoke   Stage = "before_invoke"
	RPC            Stage = "rpc"
	ReadOperation  Kind  = "read"
	WriteOperation Kind  = "write"
)

type CallError struct {
	Stage       Stage
	Kind        Kind
	Uncommitted bool
	Expired     bool
	cause       error
}

func (f *CallError) Error() string {
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}
func (f *CallError) Unwrap() error { return f.cause }

func (t *Target[C]) reportFailure(ctx context.Context, f *CallError) error {
	evidence := "none"
	if f.Stage != RPC {
		evidence = "local"
	} else if f.Uncommitted {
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
	if st, ok := status.FromError(f.cause); ok {
		add("grpc_code", st.Code().String())
	}
	slog.LogAttrs(ctx, slog.LevelWarn, "delegated RPC failure", fields...)
	trace.SpanFromContext(ctx).AddEvent("delegated RPC failure", trace.WithAttributes(attrs...))
	return f
}

type method[C, Q, R any] = func(C, context.Context, *Q, ...grpc.CallOption) (*R, error)

func Read[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q) (*R, error) {
	return call(ctx, target, scopes, invoke, req, ReadOperation)
}

func Write[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q) (*R, error) {
	return call(ctx, target, scopes, invoke, req, WriteOperation)
}

func call[C, Q, R any](ctx context.Context, target *Target[C], scopes []string, invoke method[C, Q, R], req *Q, kind Kind) (*R, error) {
	if !target.Valid() || invoke == nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: BeforeInvoke, cause: identity.ErrConfig})
	}
	stage, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()
	ex := target.exchanger
	creds, err := ex.Exchange(stage, target.name, scopes...)
	if err != nil {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: Exchange, Expired: errors.Is(err, identity.ErrExpired), cause: err,
		})
	}
	outgoing := metadata.NewOutgoingContext(stage, nil)
	if ex.Expired(creds) {
		return nil, target.reportFailure(ctx, &CallError{
			Kind: kind, Stage: BeforeInvoke, Expired: true, cause: status.Error(codes.Unauthenticated, "expired"),
		})
	}
	if err := stage.Err(); err != nil {
		return nil, target.reportFailure(ctx, &CallError{Kind: kind, Stage: BeforeInvoke, cause: status.FromContextError(err).Err()})
	}
	var trailer metadata.MD
	reply, err := invoke(target.client, outgoing, req, grpc.PerRPCCredentials(creds), grpc.Trailer(&trailer))
	if err == nil {
		return reply, nil
	}
	at := RPC
	if rpcclient.NotInvoked(err) {
		at = BeforeInvoke
	}
	code := status.Code(err)
	return nil, target.reportFailure(ctx, &CallError{
		Kind: kind, Stage: at, Uncommitted: peer.Uncommitted(trailer),
		Expired: ex.Expired(creds), cause: status.Error(code, code.String()),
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
	delegation.WriteRPCProblem(w, r, f, delegation.RPCOutcome{
		Read: f.Kind == ReadOperation, BeforeInvoke: f.Stage == BeforeInvoke,
		Expired: f.Expired, Uncommitted: f.Uncommitted,
	})
}
