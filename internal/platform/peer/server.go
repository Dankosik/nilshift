package peer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"

	"example.com/backend/internal/platform/peer/internal/rpcotel"
	"example.com/backend/internal/platform/peer/rpctls"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltrace"
)

const (
	maxHeaderBytes       = 8 << 10
	maxConnectionIdle    = 5 * time.Minute
	wrapUpWait           = time.Second
	minForceStopWait     = 500 * time.Millisecond
	maxConcurrentRPCs    = 1024
	healthStreamHeadroom = 1
)

var (
	ErrListen       = errors.New("listen_failed")
	ErrServe        = errors.New("serve_failed")
	ErrDrainTimeout = errors.New("rpc_drain_timeout")
)

type serverOptions struct {
	onDrain        func(shutdownDeadline time.Time)
	ready          []func(context.Context) bool
	unary          []grpc.UnaryServerInterceptor
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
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
	wrapUp       time.Duration
	slots        chan struct{}

	mu            sync.Mutex
	started       bool
	stopped       bool
	drainAt       atomic.Pointer[time.Time]
	stopSignal    chan struct{}
	stopDone      chan struct{}
	drainTimedOut bool
	grpcServer    *grpc.Server
	healthServer  *health.Server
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
	return newTLSServer(c, files, peers, register, opts)
}

func NewServiceServer(c service.Server, files TLS, allowedPeers, methods []string, register func(*grpc.Server), opts ...ServerOption) (*Server, error) {
	peers, err := rpctls.NewPeerSet(allowedPeers)
	if err != nil {
		return nil, err
	}
	guard, err := serviceOnlyInterceptor(peers, methods)
	if err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return newTLSServer(c, files, peers, register, append([]ServerOption{WithUnaryInterceptors(guard)}, opts...))
}

func newTLSServer(c service.Server, files TLS, peers *rpctls.PeerSet, register func(*grpc.Server), opts []ServerOption) (*Server, error) {
	creds, err := peers.ServerCredentials(files)
	if err != nil {
		return nil, err
	}
	return newServer(c, peers, creds, register, opts)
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
		wrapUp:       wrapUpWait,
		slots:        make(chan struct{}, c.MaxConcurrent),
		stopSignal:   make(chan struct{}),
		stopDone:     make(chan struct{}),
	}, nil
}

func (s *Server) Serve(ctx context.Context) error {
	return s.serve(ctx, func() (net.Listener, error) {
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.cfg.ListenOn)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, ErrListen
		}
		return lis, nil
	})
}

func (s *Server) serveWithListener(ctx context.Context, lis net.Listener) error {
	if lis == nil {
		return errors.New("RPC server requires a listener")
	}
	opened := false
	err := s.serve(ctx, func() (net.Listener, error) {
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
	alreadyStopped, err := s.claimStart(ctx)
	if err != nil {
		return err
	}
	if alreadyStopped {
		return nil
	}
	g, h := s.newGRPCServer(ctx)
	var lis net.Listener
	if err = s.registerServices(g); err == nil {
		lis, err = open()
	}
	if err != nil {
		g.Stop()
		s.markAborted()
		return err
	}
	return s.serveBound(ctx, lis, g, h)
}

func (s *Server) registerServices(g *grpc.Server) (err error) {
	defer func() {
		if recover() != nil {
			err = configerr.ErrAssembly
		}
	}()
	s.register(g)
	return nil
}

func (s *Server) claimStart(ctx context.Context) (alreadyStopped bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return false, errors.New("RPC server already started")
	}
	s.started = true
	if s.stopped {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		s.abortLocked()
		return false, err
	}
	return false, nil
}

func (s *Server) markAborted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.abortLocked()
}

func (s *Server) abortLocked() {
	s.beginDrainLocked()
	if !s.stopped {
		s.stopped = true
		close(s.stopSignal)
		close(s.stopDone)
	}
}

func (s *Server) newGRPCServer(ctx context.Context) (*grpc.Server, *health.Server) {
	c := s.cfg
	timeout := time.Duration(c.TimeoutMillis) * time.Millisecond
	draining := func() bool { return s.drainAt.Load() != nil || ctx.Err() != nil }
	unary := []grpc.UnaryServerInterceptor{unaryServer(s.slots, timeout, draining, s.allowedPeers)}
	unary = append(unary, s.options.unary...)
	handler := rpcotel.Server(s.options.meterProvider, s.options.tracerProvider)
	opts := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: maxConnectionIdle}),
		grpc.InTapHandle(withTapTimeout(timeout)),
		grpc.ConnectionTimeout(min(timeout, 2*time.Second)),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		grpc.MaxRecvMsgSize(int(c.MaxBytes)),
		grpc.MaxSendMsgSize(int(c.MaxBytes)),
		grpc.MaxConcurrentStreams(uint32(min(max(c.MaxConcurrent, 1), maxConcurrentRPCs) + healthStreamHeadroom)),
		grpc.StatsHandler(tapStatsHandler{handler}),
		grpc.ChainUnaryInterceptor(unary...),
		grpc.ChainStreamInterceptor(disableStream),
	}
	if s.creds != nil {
		opts = append(opts, grpc.Creds(s.creds))
	}
	g := grpc.NewServer(opts...)
	h := health.NewServer()
	healthpb.RegisterHealthServer(g, &readinessHealthServer{base: h, ready: s.options.ready, draining: draining})
	return g, h
}

func (s *Server) serveBound(ctx context.Context, lis net.Listener, g *grpc.Server, h *health.Server) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		g.Stop()
		_ = lis.Close()
		return nil
	}
	if err := ctx.Err(); err != nil {
		s.abortLocked()
		s.mu.Unlock()
		g.Stop()
		return errors.Join(err, lis.Close())
	}
	if s.drainAt.Load() != nil {
		h.Shutdown()
	}
	s.grpcServer = g
	s.healthServer = h
	s.mu.Unlock()

	defer func() { _ = lis.Close() }()
	service.LogRuntime(ctx, "rpc")

	serveDone := make(chan struct{})
	var watcher sync.WaitGroup
	watcher.Go(func() {
		select {
		case <-ctx.Done():
			s.beginDrain()
			if s.wrapUp > 0 {
				timer := time.NewTimer(s.wrapUp)
				select {
				case <-timer.C:
				case <-s.stopSignal:
					timer.Stop()
				case <-serveDone:
					timer.Stop()
					return
				}
			}
			s.Stop()
		case <-s.stopSignal:
		case <-serveDone:
		}
	})

	err := g.Serve(lis)
	close(serveDone)
	s.Stop()
	watcher.Wait()
	if s.drainTimedOut {
		return errors.Join(ErrServe, ErrDrainTimeout)
	}
	if err == nil || errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return ErrServe
}

func (s *Server) Stop() {
	if s == nil || s.register == nil {
		return
	}
	s.mu.Lock()
	s.beginDrainLocked()
	if s.stopped {
		done := s.stopDone
		s.mu.Unlock()
		<-done
		return
	}
	s.stopped = true
	close(s.stopSignal)
	g := s.grpcServer
	drainAt := *s.drainAt.Load()
	done := s.stopDone
	s.mu.Unlock()

	defer close(done)
	if g == nil {
		return
	}
	timer := time.NewTimer(s.forceStopBudget(drainAt))
	defer timer.Stop()
	drained := make(chan struct{})
	go func() {
		g.GracefulStop()
		close(drained)
	}()
	select {
	case <-drained:
	case <-timer.C:
		s.drainTimedOut = len(s.slots) != 0
		g.Stop()
	}
}

func (s *Server) beginDrain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beginDrainLocked()
}

func (s *Server) beginDrainLocked() {
	if s.drainAt.Load() == nil {
		now := time.Now()
		s.drainAt.Store(&now)
		if s.options.onDrain != nil {
			s.options.onDrain(now.Add(time.Duration(s.cfg.ShutdownWaitMillis) * time.Millisecond))
		}
	}
	if s.healthServer != nil {
		s.healthServer.Shutdown()
	}
}

func (s *Server) forceStopBudget(drainAt time.Time) time.Duration {
	timeout := time.Duration(s.cfg.TimeoutMillis) * time.Millisecond
	total := max(wrapUpWait, timeout) + minForceStopWait
	return max(minForceStopWait, total-time.Since(drainAt))
}
