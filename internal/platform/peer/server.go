package peer

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"example.com/backend/internal/platform/peer/internal/rpcotel"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

const (
	maxHeaderBytes        = 8 << 10
	maxConnectionIdle     = 5 * time.Minute
	refusalStreamHeadroom = 1
)

type serverOptions struct {
	onDrain              func(shutdownDeadline time.Time)
	ready                []func(context.Context) bool
	unary                []grpc.UnaryServerInterceptor
	requiredUnaryMethods []string
	meterProvider        metric.MeterProvider
	tracerProvider       trace.TracerProvider
}

type ServerOption func(*serverOptions) error

func WithDrainSignal(signal func(shutdownDeadline time.Time)) ServerOption {
	return func(o *serverOptions) error {
		if signal == nil || o.onDrain != nil {
			return configerr.ErrAssembly
		}
		o.onDrain = signal
		return nil
	}
}

func WithReadiness(ready func(context.Context) bool) ServerOption {
	return func(o *serverOptions) error {
		if ready == nil {
			return fmt.Errorf("RPC readiness probe must not be nil: %w", configerr.ErrAssembly)
		}
		o.ready = append(o.ready, ready)
		return nil
	}
}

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

func WithMeterProvider(mp metric.MeterProvider) ServerOption {
	return func(o *serverOptions) error {
		o.meterProvider = mp
		return nil
	}
}

func WithTracerProvider(tp trace.TracerProvider) ServerOption {
	return func(o *serverOptions) error {
		o.tracerProvider = tp
		return nil
	}
}

type Server struct {
	cfg          service.Server
	register     func(*grpc.Server)
	options      serverOptions
	allowedPeers *rpctls.PeerSet
	creds        credentials.TransportCredentials
	started      atomic.Bool
	slots        chan struct{}
}

func NewServer(c service.LocalConfig, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newServer(c.Server(), nil, nil, register, opts)
}

type TLS = rpctls.TLS

func NewTLSServer(c service.Server, files TLS, allowedPeers []string, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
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
	return newServer(c, peers, creds, register, opts)
}

func NewServiceServer(c service.Server, files TLS, access ServiceAccess, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	grants, err := access.freeze()
	if err != nil {
		return nil, err
	}
	s, err := NewTLSServer(c, files, slices.Collect(maps.Keys(grants)), register, opts...)
	if err != nil {
		return nil, err
	}
	s.options.unary = slices.Insert(s.options.unary, 0, grants.interceptor())
	for _, methods := range grants {
		s.options.requiredUnaryMethods = append(s.options.requiredUnaryMethods, methods...)
	}
	return s, nil
}

func newServer(c service.Server, allowedPeers *rpctls.PeerSet, creds credentials.TransportCredentials, register func(*grpc.Server), serverOpts []ServerOption) (*Server, error) {
	if register == nil {
		return nil, fmt.Errorf("RPC service requires a registration function: %w", configerr.ErrAssembly)
	}
	var parsed serverOptions
	for _, opt := range serverOpts {
		if opt == nil {
			return nil, fmt.Errorf("RPC server option must not be nil: %w", configerr.ErrAssembly)
		}
		if err := opt(&parsed); err != nil {
			return nil, err
		}
	}
	oteltrace.Configure()

	return &Server{
		cfg:          c,
		register:     register,
		options:      parsed,
		allowedPeers: allowedPeers,
		creds:        creds,
		slots:        make(chan struct{}, c.MaxConcurrent),
	}, nil
}

func (s *Server) registerServices(g *grpc.Server, unaryMethods map[string]bool) (err error) {
	defer func() {
		if recover() != nil {
			err = configerr.ErrAssembly
		}
	}()
	s.register(g)
	for service, info := range g.GetServiceInfo() {
		for _, method := range info.Methods {
			if !method.IsClientStream && !method.IsServerStream {
				unaryMethods["/"+service+"/"+method.Name] = true
			}
		}
	}
	for _, method := range s.options.requiredUnaryMethods {
		if !unaryMethods[method] {
			return rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
		}
	}
	return nil
}

func (s *Server) newGRPCServer(ctx context.Context) (*grpc.Server, error) {
	c := s.cfg
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	draining := func() bool { return ctx.Err() != nil }
	unary := []grpc.UnaryServerInterceptor{unaryServer(s.slots, draining, s.allowedPeers)}
	unary = append(unary, s.options.unary...)
	handler := rpcotel.Server(s.options.meterProvider, s.options.tracerProvider)
	unaryMethods := make(map[string]bool)
	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: maxConnectionIdle}),
		grpc.InTapHandle(withTapTimeout(timeout)),
		grpc.ConnectionTimeout(min(timeout, 2*time.Second)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(c.MaxBytes)),
		grpc.MaxSendMsgSize(int(c.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(cap(s.slots), math.MaxInt32)) + refusalStreamHeadroom),
		grpc.StatsHandler(tapStatsHandler{handler, unaryMethods}),
		grpc.UnknownServiceHandler(rejectUnsupported),
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(disableStream),
	}
	if s.creds != nil {
		opts = append(opts, grpc.Creds(s.creds))
	}
	g := grpc.NewServer(opts...)
	healthpb.RegisterHealthServer(g, &readinessHealthServer{ready: s.options.ready, draining: draining})
	if err := s.registerServices(g, unaryMethods); err != nil {
		g.Stop()
		return nil, err
	}
	return g, nil
}
