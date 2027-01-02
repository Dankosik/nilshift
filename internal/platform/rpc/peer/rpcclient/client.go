// Package rpcclient constructs unary gRPC client connections with per-call
// deadline and caller-reserve budgets, disabled retries and proxies, public
// status scrubbing, and health probing.
package rpcclient

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"regexp"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcotel"
	"example.com/backend/internal/platform/rpc/peer/internal/rpcstatus"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/endpoint"
)

const maxHeaderBytes = 8 << 10

var (
	errCallerReserve = errors.New("caller reserve exhausted")
	peerNamePattern  = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

type clientOptions struct {
	peerName       string
	reserve        time.Duration
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

// Option configures optional instrumentation on an outbound gRPC client.
type Option func(*clientOptions)

// WithMeterProvider configures the OpenTelemetry meter provider for client RPC
// metrics.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(o *clientOptions) {
		o.meterProvider = mp
	}
}

// WithTracerProvider configures the OpenTelemetry tracer provider for client
// RPC spans.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *clientOptions) {
		o.tracerProvider = tp
	}
}

func (o *clientOptions) apply(opts []Option) error {
	if !peerNamePattern.MatchString(o.peerName) {
		return rpctls.ErrConfig.Field("PeerName", configerr.Invalid)
	}
	for _, opt := range opts {
		if opt == nil {
			return configerr.ErrAssembly
		}
		opt(o)
	}
	return nil
}

// Target aliases [service.Peer] for outbound gRPC peer address and timeout
// settings.
type Target = service.Peer

// Caller aliases [service.Caller] for the calling server's message size and
// request timeout bounds.
type Caller = service.Caller

// ConnectLocal opens a plaintext loopback gRPC connection for local services.
// Outbound calls cap deadlines to target.TimeoutMillis while preserving
// [budget.CallerReserve] for the caller unless [WithReserve] was already
// applied. Proxy use, gRPC retries, and service configs are disabled; the
// caller owns closing the returned connection.
func ConnectLocal(peerName string, caller Caller, target Target, opts ...Option) (*grpc.ClientConn, error) {
	client := clientOptions{peerName: peerName, reserve: budget.CallerReserve}
	if err := client.apply(opts); err != nil {
		return nil, err
	}
	if err := target.ValidateLocalCaller(caller); err != nil {
		return nil, err
	}
	return client.connect(caller.MaxBytes, target, insecure.NewCredentials())
}

// ConnectTLS opens a mutual TLS 1.3 gRPC connection verified against
// serverName. Outbound calls cap deadlines to target.TimeoutMillis while
// preserving [budget.CallerReserve] for the caller unless [WithReserve] was
// already applied. Proxy use, gRPC retries, and service configs are disabled;
// the caller owns closing the returned connection.
func ConnectTLS(peerName string, caller Caller, target Target, files rpctls.TLS, serverName string, opts ...Option) (*grpc.ClientConn, error) {
	client := clientOptions{peerName: peerName, reserve: budget.CallerReserve}
	if err := client.apply(opts); err != nil {
		return nil, err
	}
	if err := target.ValidateCaller(caller); err != nil {
		return nil, err
	}
	return client.connectTLS(caller.MaxBytes, target, files, serverName)
}

// ConnectWorkerTLS opens a mutual TLS 1.3 gRPC connection for background
// workers without subtracting a caller reserve from call deadlines. Message
// send and receive sizes are bounded by maxBytes; the caller owns closing the
// returned connection.
func ConnectWorkerTLS(peerName string, maxBytes int64, target Target, files rpctls.TLS, serverName string, opts ...Option) (*grpc.ClientConn, error) {
	client := clientOptions{peerName: peerName, reserve: 0}
	if err := client.apply(opts); err != nil {
		return nil, err
	}
	if err := service.ValidateMaxBytes(maxBytes); err != nil {
		return nil, err
	}
	if _, _, err := endpoint.Target(target.Target); err != nil {
		return nil, rpctls.ErrConfig.Field("Target", configerr.Invalid)
	}
	if target.TimeoutMillis <= 0 || target.TimeoutMillis > math.MaxInt64/int64(time.Millisecond) {
		return nil, rpctls.ErrConfig.Field("TimeoutMillis", configerr.OutOfRange)
	}
	return client.connectTLS(maxBytes, target, files, serverName)
}

func (o *clientOptions) connectTLS(maxBytes int64, target Target, files rpctls.TLS, serverName string) (*grpc.ClientConn, error) {
	creds, err := files.ClientCredentials(serverName)
	if err != nil {
		return nil, err
	}
	return o.connect(maxBytes, target, creds)
}

func (o *clientOptions) connect(maxBytes int64, target Target, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	timeout := time.Duration(target.TimeoutMillis) * time.Millisecond
	conn, err := grpc.NewClient("dns:///"+target.Target,
		grpc.WithTransportCredentials(creds),
		grpc.WithNoProxy(),
		grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(),
		grpc.WithMaxHeaderListSize(maxHeaderBytes),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallSendMsgSize(int(maxBytes)),
			grpc.MaxCallRecvMsgSize(int(maxBytes)),
		),
		grpc.WithStatsHandler(rpcotel.Client(o.peerName, o.meterProvider, o.tracerProvider)),
		grpc.WithUnaryInterceptor(callBudget(o.peerName, timeout, o.reserve)),
	)
	if err != nil {
		return nil, errors.New("RPC client initialization failed")
	}
	return conn, nil
}

type unreservedContextKey struct{}

// WithReserve shortens ctx's deadline by reserve so the caller retains time to
// persist state or write a reply after outbound RPCs. Marking the context also
// prevents the client interceptor from subtracting [budget.CallerReserve] a
// second time. The caller must invoke the returned cancel function.
func WithReserve(ctx context.Context, reserve time.Duration) (context.Context, context.CancelFunc) {
	end, ok := ctx.Deadline()
	if !ok || reserve <= 0 {
		return context.WithCancel(ctx)
	}
	if ctx.Value(unreservedContextKey{}) == nil {
		ctx = context.WithValue(ctx, unreservedContextKey{}, ctx)
	}
	return context.WithDeadlineCause(ctx, end.Add(-reserve), errCallerReserve)
}

type stoppedBeforeDispatchError struct{ error }

func (e stoppedBeforeDispatchError) Unwrap() error { return e.error }

func (e stoppedBeforeDispatchError) GRPCStatus() *status.Status { return status.Convert(e.error) }

// StoppedBeforeDispatch reports whether the client interceptor aborted the RPC
// before invoking the transport because the context or caller reserve was
// already done, guaranteeing the peer did not receive the request.
func StoppedBeforeDispatch(err error) bool {
	_, ok := errors.AsType[stoppedBeforeDispatchError](err)
	return ok
}

func callContext(parent context.Context, timeout, reserve time.Duration) (context.Context, context.CancelFunc) {
	if reserve == 0 || parent.Value(unreservedContextKey{}) != nil {
		return context.WithTimeout(parent, timeout)
	}
	return budget.OperationContextWithReserve(parent, timeout, reserve)
}

func callerActive(parent context.Context, cause error) bool {
	caller, reserved := parent.Value(unreservedContextKey{}).(context.Context)
	if reserved && errors.Is(cause, errCallerReserve) {
		return caller.Err() == nil
	}
	return parent.Err() == nil
}

func callBudget(peerName string, timeout, reserve time.Duration) grpc.UnaryClientInterceptor {
	return func(parent context.Context, fullMethod string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		ctx, cancel := callContext(parent, timeout, reserve)
		defer cancel()
		if cause := ctx.Err(); cause != nil {
			st := status.FromContextError(cause)
			outcome := rpcOutcome(st.Code())
			if st.Code() == codes.DeadlineExceeded && callerActive(parent, context.Cause(ctx)) {
				outcome = "budget_exhausted"
			}
			logClientCall(parent, peerName, fullMethod, st.Code(), outcome, time.Since(start), false)
			return stoppedBeforeDispatchError{st.Err()}
		}

		err := rpcstatus.Public(invoke(ctx, fullMethod, req, reply, conn, opts...))
		code := status.Code(err)
		outcome := rpcOutcome(code)
		if code == codes.OK && fullMethod == health.Health_Check_FullMethodName {
			probe, ok := reply.(*health.HealthCheckResponse)
			if !ok || probe.GetStatus() == health.HealthCheckResponse_SERVING {
				return nil
			}
			outcome = "not_serving"
		}
		deadline, bounded := ctx.Deadline()
		localDeadlineExpired := code == codes.DeadlineExceeded && bounded && !time.Now().Before(deadline)
		logClientCall(ctx, peerName, fullMethod, code, outcome, time.Since(start), localDeadlineExpired)
		return err
	}
}

func rpcOutcome(code codes.Code) string {
	switch code {
	case codes.OK:
		return "ok"
	case codes.DeadlineExceeded:
		return "timeout"
	case codes.Unavailable:
		return "unavailable"
	case codes.PermissionDenied, codes.Unauthenticated:
		return "denied"
	case codes.Canceled:
		return "canceled"
	case codes.ResourceExhausted:
		return "resource_exhausted"
	default:
		return "failed"
	}
}

func logClientCall(ctx context.Context, peerName, fullMethod string, code codes.Code, outcome string, elapsed time.Duration, localDeadlineExpired bool) {
	level := slog.LevelInfo
	if outcome == "budget_exhausted" {
		level = slog.LevelWarn
	}
	attrs := []slog.Attr{
		slog.String("peer", peerName),
		slog.String("rpc_method", fullMethod),
		slog.String("grpc_code", code.String()),
		slog.String("outcome", outcome),
		slog.Duration("duration", elapsed),
	}
	if localDeadlineExpired {
		attrs = append(attrs, slog.Bool("local_deadline_expired", true))
	}
	slog.LogAttrs(ctx, level, "rpc client", attrs...)
}

// Read executes a read-only unary RPC, normalizing local cancellation to
// [context.Canceled], deadline expiry to [context.DeadlineExceeded], and
// server-side ResourceExhausted responses marked uncommitted to
// [codes.Unavailable].
func Read[Q, R any](ctx context.Context, invoke func(context.Context, *Q, ...grpc.CallOption) (*R, error), req *Q) (*R, error) {
	if invoke == nil {
		return nil, configerr.ErrAssembly
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var trailer metadata.MD
	reply, err := invoke(ctx, req, grpc.Trailer(&trailer))
	if err := readError(ctx, err, trailer); err != nil {
		return nil, err
	}
	return reply, nil
}

func readError(ctx context.Context, err error, trailer metadata.MD) error {
	code := status.Code(err)
	if code == codes.Canceled && errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	if code == codes.DeadlineExceeded {
		return context.DeadlineExceeded
	}
	if code == codes.ResourceExhausted && rpcstatus.Uncommitted(trailer) {
		return status.Error(codes.Unavailable, "busy")
	}
	return err
}

// Ready calls grpc.health.v1.Health/Check for the empty service name on conn
// and reports whether the peer returned SERVING.
func Ready(ctx context.Context, conn *grpc.ClientConn) bool {
	if conn == nil {
		return false
	}
	reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{})
	return err == nil && reply.GetStatus() == health.HealthCheckResponse_SERVING
}
