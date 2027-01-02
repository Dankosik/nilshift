// Package peer provides a unary-only gRPC server with mutual TLS 1.3 peer
// authentication, per-peer method allowlists, bounded concurrency and request
// deadlines, readiness health checks, and graceful drain.
package peer

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"example.com/backend/internal/platform/rpc/peer/internal/rpcotel"
	"example.com/backend/internal/platform/rpc/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

const (
	maxHeaderBytes        = 8 << 10
	maxConnectionIdle     = 5 * time.Minute
	maxConnectionTimeout  = 2 * time.Second
	refusalStreamHeadroom = 1
)

type serverOptions struct {
	creds                credentials.TransportCredentials
	onDrain              func(shutdownDeadline time.Time)
	ready                []func(context.Context) bool
	unary                []grpc.UnaryServerInterceptor
	requiredUnaryMethods []string
	meterProvider        metric.MeterProvider
	tracerProvider       trace.TracerProvider
}

// ServerOption configures optional behavior on a [Server].
type ServerOption func(*serverOptions) error

// WithDrainSignal registers a single callback invoked once with the configured
// shutdown deadline when Serve or ServeOn enters drain or exits early.
// Passing nil or specifying this option more than once fails construction.
func WithDrainSignal(signal func(shutdownDeadline time.Time)) ServerOption {
	return func(o *serverOptions) error {
		if signal == nil {
			return fmt.Errorf("RPC drain signal must not be nil: %w", configerr.ErrAssembly)
		}
		if o.onDrain != nil {
			return fmt.Errorf("RPC drain signal already configured: %w", configerr.ErrAssembly)
		}
		o.onDrain = signal
		return nil
	}
}

// WithReadiness appends a readiness probe evaluated by grpc.health.v1.Health/Check
// for the empty service name. All probes must return true while not draining
// for the server to report SERVING.
func WithReadiness(ready func(context.Context) bool) ServerOption {
	return func(o *serverOptions) error {
		if ready == nil {
			return fmt.Errorf("RPC readiness probe must not be nil: %w", configerr.ErrAssembly)
		}
		o.ready = append(o.ready, ready)
		return nil
	}
}

// WithUnaryInterceptors appends unary server interceptors that run inside the
// server's admission, timeout, panic-recovery, and error-scrubbing wrapper and
// after mTLS peer authentication when TLS is enabled.
func WithUnaryInterceptors(interceptors ...grpc.UnaryServerInterceptor) ServerOption {
	return func(o *serverOptions) error {
		for _, interceptor := range interceptors {
			if interceptor == nil {
				return fmt.Errorf("RPC unary interceptor must not be nil: %w", configerr.ErrAssembly)
			}
		}
		o.unary = append(o.unary, interceptors...)
		return nil
	}
}

// WithRequiredUnaryMethods requires each full gRPC method name
// ("/package.Service/Method") to be registered as a unary RPC when the server
// starts; missing or streaming methods fail startup.
func WithRequiredUnaryMethods(methods ...string) ServerOption {
	return func(o *serverOptions) error {
		for _, method := range methods {
			if !ValidFullMethod(method) {
				return rpctls.ErrConfig.Field("AllowedMethods", configerr.Invalid)
			}
		}
		o.requiredUnaryMethods = append(o.requiredUnaryMethods, methods...)
		return nil
	}
}

// WithMeterProvider configures the OpenTelemetry meter provider used for
// server RPC metrics.
func WithMeterProvider(mp metric.MeterProvider) ServerOption {
	return func(o *serverOptions) error {
		o.meterProvider = mp
		return nil
	}
}

// WithTracerProvider configures the OpenTelemetry tracer provider used for
// server RPC spans.
func WithTracerProvider(tp trace.TracerProvider) ServerOption {
	return func(o *serverOptions) error {
		o.tracerProvider = tp
		return nil
	}
}

// Server is a single-use, unary-only gRPC server. It enforces concurrency
// slots, per-RPC deadline caps, header and message size bounds, panic recovery,
// public error scrubbing, and rejects streaming or unknown methods with
// Unimplemented.
type Server struct {
	cfg      service.Server
	register func(*grpc.Server)
	options  serverOptions
	started  atomic.Bool
	slots    chan struct{}
}

// NewServer constructs a plaintext loopback unary gRPC server validated against c.
func NewServer(c service.LocalConfig, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(c.Server(), register, serverOptions{}, opts)
}

// TLS aliases [rpctls.TLS] for server mutual TLS file configuration.
type TLS = rpctls.TLS

// NewTLSServer constructs a mutual TLS 1.3 unary gRPC server that verifies
// each client certificate against exact DNS SAN matches in allowedPeers and
// attaches the matched identity to the request context (read via [Identity]).
func NewTLSServer(c service.Server, files TLS, allowedPeers []string, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	return newTLSServer(c, files, allowedPeers, register, serverOptions{}, opts)
}

// NewServiceServer constructs a mutual TLS 1.3 unary gRPC server enforcing the
// per-peer method allowlists and metadata restrictions defined in access. Every
// granted method is verified to be registered as a unary RPC on startup.
func NewServiceServer(c service.Server, files TLS, access ServiceAccess, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	policy, err := access.freeze()
	if err != nil {
		return nil, err
	}
	return newTLSServer(c, files, policy.peerNames(), register, serverOptions{
		unary:                []grpc.UnaryServerInterceptor{policy.authorize},
		requiredUnaryMethods: policy.requiredMethods(),
	}, opts)
}

func newTLSServer(c service.Server, files TLS, allowedPeers []string, register func(*grpc.Server), base serverOptions, opts []ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	peers, err := rpctls.NewPeerSet(allowedPeers)
	if err != nil {
		return nil, err
	}
	creds, err := peers.ServerCredentials(files)
	if err != nil {
		return nil, err
	}
	base.creds = creds
	base.unary = append([]grpc.UnaryServerInterceptor{authenticatePeer(peers)}, base.unary...)
	return newServer(c, register, base, opts)
}

func newServer(c service.Server, register func(*grpc.Server), base serverOptions, opts []ServerOption) (*Server, error) {
	if register == nil {
		return nil, fmt.Errorf("RPC service requires a registration function: %w", configerr.ErrAssembly)
	}
	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("RPC server option must not be nil: %w", configerr.ErrAssembly)
		}
		if err := opt(&base); err != nil {
			return nil, err
		}
	}
	oteltrace.Configure()

	return &Server{
		cfg:      c,
		register: register,
		options:  base,
		slots:    make(chan struct{}, c.MaxConcurrent),
	}, nil
}

func (s *Server) requestTimeout() time.Duration {
	return time.Duration(s.cfg.TimeoutMillis) * time.Millisecond
}

func (s *Server) shutdownWait() time.Duration {
	return time.Duration(s.cfg.ShutdownWaitMillis) * time.Millisecond
}

type unaryMethodSet map[string]bool

func (m unaryMethodSet) record(g *grpc.Server) {
	for serviceName, info := range g.GetServiceInfo() {
		for _, method := range info.Methods {
			if !method.IsClientStream && !method.IsServerStream {
				m["/"+serviceName+"/"+method.Name] = true
			}
		}
	}
}

func (m unaryMethodSet) contains(method string) bool {
	return m[method]
}

func (s *Server) registerServices(g *grpc.Server, unaryMethods unaryMethodSet) (err error) {
	defer func() {
		if recover() != nil {
			err = configerr.ErrAssembly
		}
	}()
	s.register(g)
	unaryMethods.record(g)
	for _, method := range s.options.requiredUnaryMethods {
		if !unaryMethods.contains(method) {
			return rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
		}
	}
	return nil
}

func (s *Server) newGRPCServer(drainCtx context.Context) (*grpc.Server, error) {
	timeout := s.requestTimeout()
	draining := func() bool { return drainCtx.Err() != nil }
	otelHandler := rpcotel.Server(s.options.meterProvider, s.options.tracerProvider)
	unaryMethods := make(unaryMethodSet)
	interceptors := make([]grpc.UnaryServerInterceptor, 0, 1+len(s.options.unary))
	interceptors = append(interceptors, unaryServer(s.slots, draining))
	interceptors = append(interceptors, s.options.unary...)
	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: maxConnectionIdle}),
		grpc.InTapHandle(withTapTimeout(timeout)),
		grpc.ConnectionTimeout(min(timeout, maxConnectionTimeout)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(s.cfg.MaxBytes)),
		grpc.MaxSendMsgSize(int(s.cfg.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(cap(s.slots), math.MaxInt32)) + refusalStreamHeadroom),
		grpc.StatsHandler(serverStatsHandler{Handler: otelHandler, unary: unaryMethods}),
		grpc.UnknownServiceHandler(rejectUnsupported),
		grpc.ChainUnaryInterceptor(interceptors...),
		grpc.ChainStreamInterceptor(disableStream),
	}
	if s.options.creds != nil {
		opts = append(opts, grpc.Creds(s.options.creds))
	}
	g := grpc.NewServer(opts...)
	healthpb.RegisterHealthServer(g, &readinessHealthServer{ready: s.options.ready, draining: draining})
	if err := s.registerServices(g, unaryMethods); err != nil {
		g.Stop()
		return nil, err
	}
	return g, nil
}
