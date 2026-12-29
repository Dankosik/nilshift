package jetstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlskeypair"
	"example.com/backend/internal/platform/tlsroots"
)

type Config struct {
	URL         string `json:"URL" yaml:"URL"`
	CAFile      string `json:"CAFile" yaml:"CAFile"`
	CertFile    string `json:"CertFile" yaml:"CertFile"`
	KeyFile     string `json:"KeyFile" yaml:"KeyFile"`
	InboxPrefix string `json:"InboxPrefix" yaml:"InboxPrefix"`
}

type Client struct {
	Conn *nats.Conn
	JS   js.JetStream

	closed   chan struct{}
	denied   atomic.Bool
	draining atomic.Bool
	failed   atomic.Bool
}

const openTimeout = 3 * time.Second

var (
	ErrConfig      = configerr.New("jetstream")
	ErrPermission  = errors.New("jetstream_access_denied")
	ErrUnavailable = errors.New("jetstream_unavailable")
	ErrDrain       = errors.New("jetstream_drain")
	inbox          = regexp.MustCompile(`^_INBOX\.[a-zA-Z0-9_-]+$`)
)

func (c *Client) Ready() bool {
	return c != nil && c.Conn != nil && c.Conn.IsConnected() && !c.permissionDenied()
}

func (c *Client) permissionDenied() bool {
	return c.denied.Load() || errors.Is(c.Conn.LastError(), nats.ErrPermissionViolation)
}

func Open(parent context.Context, cfg Config) (*Client, error) {
	return openWithDialer(parent, cfg, &net.Dialer{}, openTimeout)
}

func openWithDialer(parent context.Context, cfg Config, tcp *net.Dialer, timeout time.Duration) (*Client, error) {
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if !cfg.validEndpoint() {
		return nil, ErrConfig.Field("URL", configerr.Invalid)
	}
	if !inbox.MatchString(cfg.InboxPrefix) {
		return nil, ErrConfig.Field("InboxPrefix", configerr.Invalid)
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	flushCtx, cancelFlush := context.WithCancel(ctx)
	defer cancelFlush()
	dialer := newStartupDialer(ctx, tcp)
	defer dialer.disarmConnect()
	client := &Client{closed: make(chan struct{})}
	nc, err := nats.Connect(cfg.URL,
		nats.ClientTLSConfig(cfg.clientCertificate, cfg.rootCAs),
		nats.CustomInboxPrefix(cfg.InboxPrefix), nats.IgnoreDiscoveredServers(),
		nats.SkipHostLookup(), nats.SetCustomDialer(dialer),
		nats.Timeout(timeout), nats.MaxReconnects(-1),
		nats.IgnoreAuthErrorAbort(),
		nats.ReconnectBufSize(-1), nats.DrainTimeout(timeout),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { cancelFlush() }),
		nats.ReconnectHandler(func(*nats.Conn) { client.denied.Store(false) }),
		nats.ClosedHandler(func(*nats.Conn) { close(client.closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				if !client.denied.Swap(true) {
					slog.Error(ErrPermission.Error())
				}
			} else if client.draining.Load() {
				client.failed.Store(true)
			}
		}),
	)
	if err != nil {
		return nil, openError(parent, ctx, err)
	}
	fail := func(err error) (*Client, error) {
		nc.Close()
		<-client.closed
		return nil, err
	}
	if flushCtx.Err() != nil || !nc.IsConnected() {
		return fail(openError(parent, ctx, ErrUnavailable))
	}
	if err := verifyInboxPermission(flushCtx, nc); err != nil {
		return fail(openError(parent, ctx, err))
	}
	client.Conn = nc
	client.JS, err = js.New(nc)
	nc.SetDisconnectErrHandler(nil)
	if err != nil || !nc.IsConnected() {
		return fail(openError(parent, ctx, ErrUnavailable))
	}
	dialer.disarmConnect()
	if err := openError(parent, flushCtx, nil); err != nil {
		return fail(err)
	}
	dialer.enableReconnect()
	return client, nil
}

func verifyInboxPermission(ctx context.Context, nc *nats.Conn) error {
	sub, err := nc.SubscribeSync(nc.NewInbox() + ".*")
	if err != nil {
		return err
	}
	if err := nc.FlushWithContext(ctx); err != nil {
		return err
	}
	if err := nc.LastError(); err != nil {
		return err
	}
	if !nc.IsConnected() {
		return ErrUnavailable
	}
	return sub.Unsubscribe()
}

func openError(parent, startup context.Context, cause error) error {
	if cause == nil {
		cause = startup.Err()
	}
	if err := parent.Err(); err != nil {
		return err
	}
	if errors.Is(cause, nats.ErrPermissionViolation) {
		return ErrPermission
	}
	if errors.Is(cause, ErrConfig) {
		return cause
	}
	deadline, _ := startup.Deadline()
	if !time.Now().Before(deadline) {
		if caller, ok := parent.Deadline(); ok && caller.Equal(deadline) &&
			(cause == nil || errors.Is(cause, os.ErrDeadlineExceeded) || errors.Is(cause, context.DeadlineExceeded)) {
			return context.DeadlineExceeded
		}
		return ErrUnavailable
	}
	if cause != nil {
		return ErrUnavailable
	}
	return nil
}

type startupDialer struct {
	mu        sync.Mutex
	reconnect bool
	dial      func(network, address string) (net.Conn, error)
	stop      func()
}

func newStartupDialer(ctx context.Context, tcp *net.Dialer) *startupDialer {
	d := &startupDialer{}
	d.dial = func(network, address string) (net.Conn, error) {
		conn, err := tcp.DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		done := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(done)
			_ = conn.Close()
		})
		stopFn := func() {
			if !stop() {
				<-done
			}
		}
		d.mu.Lock()
		d.stop = stopFn
		d.mu.Unlock()
		return conn, nil
	}
	return d
}

func (d *startupDialer) Dial(network, address string) (net.Conn, error) {
	d.mu.Lock()
	dial, reconnect := d.dial, d.reconnect
	d.dial = nil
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
	stop := d.stop
	d.stop = nil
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

func (cfg Config) validEndpoint() bool {
	target, ok := strings.CutPrefix(cfg.URL, "tls://")
	if !ok {
		return false
	}
	_, _, err := endpoint.Target(target)
	return err == nil
}

func (cfg Config) rootCAs() (*x509.CertPool, error) {
	roots, err := tlsroots.LoadFile(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	return roots, nil
}

func (cfg Config) clientCertificate() (tls.Certificate, error) {
	return tlskeypair.Load(cfg.CertFile, cfg.KeyFile, x509.ExtKeyUsageClientAuth, ErrConfig)
}

func (c *Client) Drain(ctx context.Context) error {
	if c == nil || c.Conn == nil || c.closed == nil {
		return ErrDrain
	}
	c.draining.Store(true)
	disconnected := c.Conn.StatusChanged(nats.DISCONNECTED)
	defer c.Conn.RemoveStatusListener(disconnected)
	if err := c.Conn.Drain(); err != nil {
		c.Conn.Close()
		return ErrDrain
	}
	select {
	case <-ctx.Done():
		c.Conn.Close()
		return ctx.Err()
	case <-c.closed:
		if c.failed.Load() || len(disconnected) != 0 {
			return ErrDrain
		}
		return nil
	}
}

func (c *Client) DrainBounded(ctx context.Context) error {
	drain, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if c.Drain(drain) != nil {
		return ErrDrain
	}
	return nil
}

func (c *Client) DrainAfterRun(ctx context.Context, runErr error) error {
	if err := c.DrainBounded(context.WithoutCancel(ctx)); err != nil {
		return errors.Join(runErr, err)
	}
	return runErr
}
