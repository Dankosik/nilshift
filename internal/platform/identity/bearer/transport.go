package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"time"
)

func newTrustTransport(roots *x509.CertPool) *http.Transport {
	return &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS13},
		Proxy:               nil,
		MaxIdleConnsPerHost: 8,
		MaxIdleConns:        16,
		IdleConnTimeout:     90 * time.Second,
	}
}

type cancelBody struct {
	io.ReadCloser
	stop   func() bool
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	b.stop()
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

type trustTransport struct {
	ctx      context.Context //nolint:containedctx // Trust lifecycle context checked during RoundTrip
	base     *http.Transport
	maxBytes int64
}

func (t trustTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.ctx == nil || t.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(t.ctx, cancel) //nolint:contextcheck // cancel in-flight request when Trust.Close cancels lifecycle context
	resp, err := t.base.RoundTrip(r.WithContext(ctx))
	if err != nil {
		stop()
		cancel()
		if t.ctx.Err() != nil {
			t.base.CloseIdleConnections()
			return nil, ErrUnavailable
		}
		return nil, err
	}
	body := io.ReadCloser(&cancelBody{ReadCloser: resp.Body, stop: stop, cancel: cancel})
	if t.ctx.Err() != nil {
		_ = body.Close()
		t.base.CloseIdleConnections()
		return nil, ErrUnavailable
	}
	if t.maxBytes > 0 {
		if resp.ContentLength > t.maxBytes {
			_ = body.Close()
			return nil, ErrUnavailable
		}
		body = http.MaxBytesReader(nil, body, t.maxBytes)
	}
	resp.Body = body
	return resp, nil
}

func (t *Trust) boundedClient() *http.Client {
	return t.httpClient(t.cfg.Timeout, t.cfg.MaxBytes)
}

func (t *Trust) Client(timeout time.Duration) *http.Client {
	return t.httpClient(max(0, timeout), 0)
}

func (t *Trust) httpClient(timeout time.Duration, maxBytes int64) *http.Client {
	client := &http.Client{
		Transport:     trustTransport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if t.initialized() && t.ctx.Err() == nil {
		client.Timeout = timeout
		client.Transport = trustTransport{ctx: t.ctx, base: t.transport, maxBytes: maxBytes}
	}
	return client
}
