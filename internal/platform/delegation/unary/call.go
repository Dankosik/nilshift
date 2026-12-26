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

type Failure struct { //nolint:errname // The delegated unary contract names the shared type Failure.
	Stage       Stage
	Kind        Kind
	Uncommitted bool
	Expired     bool
	cause       error
}

func (f *Failure) Error() string {
	return fmt.Sprintf("delegated %s failed at %s: %v", f.Kind, f.Stage, f.cause)
}
func (f *Failure) Unwrap() error { return f.cause }

func (f *Failure) reject(ctx context.Context, stage Stage, cause error) error {
	f.Stage, f.cause = stage, cause
	evidence := "none"
	if stage != RPC {
		evidence = "local"
	} else if f.Uncommitted {
		evidence = "owner"
	}
	code := status.Code(cause).String()
	slog.LogAttrs(ctx, slog.LevelWarn, "delegated RPC failure",
		slog.String("stage", string(stage)), slog.String("kind", string(f.Kind)),
		slog.String("grpc_code", code), slog.String("evidence", evidence))
	trace.SpanFromContext(ctx).AddEvent("delegated RPC failure", trace.WithAttributes(
		attribute.String("stage", string(stage)), attribute.String("kind", string(f.Kind)),
		attribute.String("grpc_code", code), attribute.String("evidence", evidence)))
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
	f := Failure{Kind: kind}
	if !target.Valid() || invoke == nil {
		return nil, f.reject(ctx, BeforeInvoke, identity.ErrConfig)
	}
	stage, cancel := rpcclient.WithReserve(ctx, budget.CallerReserve)
	defer cancel()
	ex := target.exchanger
	creds, err := ex.Exchange(stage, target.name, scopes...)
	if err != nil {
		f.Expired = errors.Is(err, identity.ErrExpired)
		return nil, f.reject(ctx, Exchange, err)
	}
	outgoing := metadata.NewOutgoingContext(stage, nil)
	if ex.Expired(creds) {
		f.Expired = true
		return nil, f.reject(ctx, BeforeInvoke, status.Error(codes.Unauthenticated, "expired"))
	}
	if err := stage.Err(); err != nil {
		return nil, f.reject(ctx, BeforeInvoke, status.FromContextError(err).Err())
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
	f.Uncommitted = peer.Uncommitted(trailer)
	f.Expired = ex.Expired(creds)
	return nil, f.reject(ctx, at, status.Error(code, code.String()))
}

func WriteProblem(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	f, ok := errors.AsType[*Failure](err)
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
