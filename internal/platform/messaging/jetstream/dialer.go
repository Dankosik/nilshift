package jetstream

import (
	"context"
	"net"
	"sync"
)

type startupDialer struct {
	mu        sync.Mutex
	reconnect bool
	dialOnce  func(network, address string) (net.Conn, error)
	disarm    func()
}

func newStartupDialer(ctx context.Context, tcp *net.Dialer) *startupDialer {
	d := &startupDialer{}
	d.dialOnce = func(network, address string) (net.Conn, error) {
		conn, err := tcp.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		d.setDisarm(watchConnCancel(ctx, conn))
		return conn, nil
	}
	return d
}

func watchConnCancel(ctx context.Context, conn net.Conn) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = conn.Close()
	})
	return func() {
		if !stop() {
			<-done
		}
	}
}

func (d *startupDialer) setDisarm(fn func()) {
	d.mu.Lock()
	d.disarm = fn
	d.mu.Unlock()
}

func (d *startupDialer) Dial(network, address string) (net.Conn, error) {
	d.mu.Lock()
	dial, reconnect := d.dialOnce, d.reconnect
	d.dialOnce = nil
	d.mu.Unlock()

	if reconnect {
		dialer := net.Dialer{Timeout: openTimeout}
		return dialer.DialContext(context.Background(), network, address)
	}
	if dial == nil {
		return nil, ErrUnavailable
	}
	return dial(network, address)
}

func (d *startupDialer) disarmConnect() {
	d.mu.Lock()
	stop := d.disarm
	d.disarm = nil
	d.mu.Unlock()

	if stop != nil {
		stop()
	}
}

func (d *startupDialer) enableReconnect() {
	d.mu.Lock()
	d.reconnect = true
	d.mu.Unlock()
}
