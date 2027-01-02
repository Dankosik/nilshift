package postgrestest

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

// Gate is a loopback TCP proxy in front of PostgreSQL that can withhold or drop
// server replies (for example to reproduce lost COMMIT replies and ErrCommitUnknown).
type Gate struct {
	// Config is a copy of the upstream postgres.Config routed through this Gate.
	Config  postgres.Config
	mu      sync.Mutex
	release chan struct{}
	waiting chan struct{}
	done    <-chan struct{}
	stop    func()
}

// NewGate starts a TCP proxy forwarding to upstream.Address and drops all
// proxied connections on t.Cleanup.
func NewGate(t testing.TB, upstream postgres.Config) *Gate {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	g := &Gate{Config: upstream, waiting: make(chan struct{}, 1), done: ctx.Done()}
	g.Config.Address = listener.Addr().String()
	var sessions sync.WaitGroup
	g.stop = sync.OnceFunc(func() {
		cancel()
		_ = listener.Close()
		sessions.Wait()
	})
	t.Cleanup(g.Drop)
	sessions.Go(func() {
		for {
			app, err := listener.Accept()
			if err != nil {
				return
			}
			sessions.Go(func() { g.forward(ctx, app, upstream.Address) })
		}
	})
	return g
}

func (g *Gate) forward(ctx context.Context, app net.Conn, upstreamAddr string) {
	db, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", upstreamAddr)
	if err != nil {
		_ = app.Close()
		return
	}
	session, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Go(func() {
		_, _ = io.Copy(db, app)
		cancel()
	})
	workers.Go(func() {
		_, _ = io.Copy(&replies{gate: g, app: app, done: session.Done()}, db)
		cancel()
	})
	<-session.Done()
	_ = app.Close()
	_ = db.Close()
	workers.Wait()
}

type replies struct {
	gate *Gate
	app  net.Conn
	done <-chan struct{}
}

func (r *replies) Write(b []byte) (int, error) {
	g := r.gate
	g.mu.Lock()
	release := g.release
	if release != nil {
		select {
		case g.waiting <- struct{}{}:
		default:
		}
	}
	g.mu.Unlock()
	if release != nil {
		select {
		case <-release:
		case <-r.done:
			return 0, net.ErrClosed
		}
	}
	return r.app.Write(b)
}

// Hold causes subsequent server-to-client reply writes to block until Release
// or Drop is called.
func (g *Gate) Hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.release != nil {
		return
	}
	select {
	case <-g.done:
		return
	default:
	}
	select {
	case <-g.waiting:
	default:
	}
	g.release = make(chan struct{})
}

// Wait blocks until at least one server reply is held by Hold, failing t if
// the gate closes or 2 seconds elapse first.
func (g *Gate) Wait(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-g.waiting:
	case <-g.done:
		t.Fatal("PostgreSQL gate closed while waiting for reply")
	case <-t.Context().Done():
		t.Fatalf("cancelled waiting for PostgreSQL reply: %v", t.Context().Err())
	case <-timer.C:
		t.Fatal("no PostgreSQL reply withheld")
	}
}

// Release unblocks any replies currently held by Hold.
func (g *Gate) Release() {
	g.mu.Lock()
	if g.release != nil {
		close(g.release)
		g.release = nil
	}
	g.mu.Unlock()
}

// Drop closes the listener and forcefully disconnects all active proxied
// connections without delivering held replies.
func (g *Gate) Drop() {
	g.stop()
}
