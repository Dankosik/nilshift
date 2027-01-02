package peer

import (
	"cmp"
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/internal/drain"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
)

const (
	wrapUpWait       = time.Second
	minForceStopWait = 500 * time.Millisecond
)

var (
	// ErrListen indicates that binding the gRPC TCP listener failed.
	ErrListen = service.ErrListen
	// ErrServe indicates a serving failure or an ungraceful shutdown.
	ErrServe = service.ErrServe
	// ErrDrainTimeout indicates that active RPC handlers did not finish within
	// the graceful drain window and had to be force-stopped.
	ErrDrainTimeout = drain.Timeout("rpc_drain_timeout")
)

// Serve binds TCP on the configured ListenOn address and serves unary RPCs
// until ctx is canceled or the listener fails. On shutdown it signals drain,
// stops admitting new work, waits up to the request timeout for in-flight RPCs
// to finish, and force-stops with [ErrDrainTimeout] if handlers remain active.
// A [Server] may only be started once.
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

// ServeOn serves unary RPCs on a caller-supplied listener whose bound address
// matches the configured ListenOn (including dual-stack IPv6 wildcard binds for
// 0.0.0.0:<port> on Unix). ServeOn takes ownership of lis and closes it even if
// startup validation fails before serving begins.
func (s *Server) ServeOn(ctx context.Context, lis net.Listener) error {
	if lis == nil {
		return configerr.ErrAssembly
	}
	opened := false
	err := s.serve(ctx, func() (net.Listener, error) {
		addr := lis.Addr()
		if addr == nil || addr.String() != s.cfg.ListenOn && !dualStackBind(lis, s.cfg.ListenOn) {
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
	g, err := s.newGRPCServer(run)
	if err != nil {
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
	stopErr := s.shutdown(g, served, start)
	select {
	case <-served:
		if serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			return service.ListenerFailure(cmp.Or(stopErr, ErrServe), serveErr)
		}
	default:
	}
	return stopErr
}

func (s *Server) shutdown(g *grpc.Server, served <-chan struct{}, start time.Time) error {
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
