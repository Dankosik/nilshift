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
	ErrListen       = service.ErrListen
	ErrServe        = service.ErrServe
	ErrDrainTimeout = drain.Timeout("rpc_drain_timeout")
)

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
