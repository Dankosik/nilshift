package peer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"sync"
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
	wrapUpWait            = time.Second
	minForceStopWait      = 500 * time.Millisecond
	refusalStreamHeadroom = 1
)

var (
	ErrListen       = errors.New("listen_failed")
	ErrServe        = errors.New("serve_failed")
	ErrDrainTimeout = errors.New("rpc_drain_timeout")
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
	unaryMethods map[string]bool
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
	s.options.unary = append([]grpc.UnaryServerInterceptor{grants.interceptor()}, s.options.unary...)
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
		unaryMethods: make(map[string]bool),
		creds:        creds,
		slots:        make(chan struct{}, c.MaxConcurrent),
	}, nil
}

func (s *Server) Serve(ctx context.Context) error {
	return s.serve(ctx, func() (net.Listener, error) {
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.cfg.ListenOn)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, service.ListenerFailure(ErrListen, err)
		}
		return lis, nil
	})
}

func (s *Server) ServeOn(ctx context.Context, lis net.Listener) error {
	if lis == nil {
		return configerr.ErrAssembly
	}
	opened := false
	err := s.serve(ctx, func() (net.Listener, error) {
		if lis.Addr() == nil || lis.Addr().String() != s.cfg.ListenOn && !dualStackBind(lis, s.cfg.ListenOn) {
			return nil, configerr.ErrAssembly
		}
		opened = true
		return lis, nil
	})
	if !opened {
		_ = lis.Close()
	}
	return err
}

func (s *Server) serve(ctx context.Context, open func() (net.Listener, error)) error {
	if s == nil || s.register == nil {
		return errors.New("RPC server is not initialized")
	}
	if ctx == nil {
		return errors.New("RPC server requires a context")
	}
	if s.started.Swap(true) {
		return errors.New("RPC server already started")
	}
	notify := sync.OnceFunc(func() {
		if s.options.onDrain != nil {
			s.options.onDrain(time.Now().Add(time.Duration(s.cfg.ShutdownWaitMillis) * time.Millisecond))
		}
	})
	defer notify()
	if err := ctx.Err(); err != nil {
		return err
	}
	run, drain := context.WithCancel(ctx)
	defer drain()
	g := s.newGRPCServer(run)
	if err := s.registerServices(g); err != nil {
		g.Stop()
		return err
	}
	if err := ctx.Err(); err != nil {
		g.Stop()
		return err
	}
	lis, err := open()
	if err != nil {
		g.Stop()
		return err
	}
	if err := ctx.Err(); err != nil {
		g.Stop()
		return errors.Join(err, lis.Close())
	}
	service.LogRuntime(ctx, "rpc")
	var serveErr error
	served := make(chan struct{})
	go func() {
		serveErr = g.Serve(lis)
		close(served)
	}()
	select {
	case <-ctx.Done():
	case <-served:
	}
	drain()
	start := time.Now()
	notify()
	stopErr := s.stop(g, served, start)
	select {
	case <-served:
		if serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			return service.ListenerFailure(cmp.Or(stopErr, ErrServe), serveErr)
		}
	default:
	}
	return stopErr
}

func (s *Server) stop(g *grpc.Server, served <-chan struct{}, start time.Time) error {
	select {
	case <-served:
	case <-time.After(wrapUpWait):
	}
	drained := make(chan struct{})
	go func() {
		g.GracefulStop()
		<-served
		close(drained)
	}()
	timeout := time.Duration(s.cfg.TimeoutMillis) * time.Millisecond
	remaining := max(wrapUpWait, timeout) - time.Since(start)
	select {
	case <-drained:
		return nil
	case <-time.After(max(remaining, 0) + minForceStopWait):
	}

	unfinished := len(s.slots) != 0
	stopped := make(chan struct{})
	go func() {
		g.Stop()
		<-drained
		close(stopped)
	}()
	select {
	case <-stopped:
		if !unfinished {
			return nil
		}
	case <-time.After(minForceStopWait):
	}
	return errors.Join(ErrServe, ErrDrainTimeout)
}

func (s *Server) registerServices(g *grpc.Server) (err error) {
	defer func() {
		if recover() != nil {
			err = configerr.ErrAssembly
		}
	}()
	s.register(g)
	for service, info := range g.GetServiceInfo() {
		for _, method := range info.Methods {
			if !method.IsClientStream && !method.IsServerStream {
				s.unaryMethods["/"+service+"/"+method.Name] = true
			}
		}
	}
	for _, method := range s.options.requiredUnaryMethods {
		if !s.unaryMethods[method] {
			return rpctls.ErrConfig.Field("AllowedMethods", configerr.Conflict)
		}
	}
	return nil
}

func (s *Server) newGRPCServer(ctx context.Context) *grpc.Server {
	c := s.cfg
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	draining := func() bool { return ctx.Err() != nil }
	handler := rpcotel.Server(s.options.meterProvider, s.options.tracerProvider)
	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: maxConnectionIdle}),
		grpc.InTapHandle(withTapTimeout(timeout)),
		grpc.ConnectionTimeout(min(timeout, 2*time.Second)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(c.MaxBytes)),
		grpc.MaxSendMsgSize(int(c.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(cap(s.slots), math.MaxInt32)) + refusalStreamHeadroom),
		grpc.StatsHandler(tapStatsHandler{handler, s.unaryMethods}),
		grpc.UnknownServiceHandler(rejectUnsupported),
		grpc.UnaryInterceptor(unaryServer(s.slots, draining, s.allowedPeers)),
		grpc.ChainUnaryInterceptor(s.options.unary...),
		grpc.ChainStreamInterceptor(disableStream),
	}
	if s.creds != nil {
		opts = append(opts, grpc.Creds(s.creds))
	}
	g := grpc.NewServer(opts...)
	healthpb.RegisterHealthServer(g, &readinessHealthServer{ready: s.options.ready, draining: draining})
	return g
}
