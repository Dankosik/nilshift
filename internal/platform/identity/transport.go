package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"time"

	"example.com/backend/internal/platform/internal/httpscheck"
	"example.com/backend/internal/platform/web/httpclient"
)

func newTrustTransport(roots *x509.CertPool, timeout time.Duration) *http.Transport {
	return &http.Transport{
		DialContext:         (&net.Dialer{Timeout: timeout}).DialContext,
		TLSHandshakeTimeout: timeout,
		TLSClientConfig:     &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS13},
		Proxy:               nil,
		MaxIdleConnsPerHost: 8,
		MaxIdleConns:        16,
		IdleConnTimeout:     90 * time.Second,
	}
}

type trustTransport struct {
	closed   <-chan struct{}
	base     *http.Transport
	maxBytes int64
}

func (t trustTransport) isClosed() bool {
	if t.closed == nil {
		return true
	}
	select {
	case <-t.closed:
		return true
	default:
		return false
	}
}

func (t trustTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.isClosed() {
		httpscheck.CloseBody(r.Body)
		return nil, ErrUnavailable
	}
	resp, err := httpscheck.RoundTrip(t.base, r)
	if err != nil {
		return nil, err
	}
	if t.maxBytes > 0 {
		if resp.ContentLength > t.maxBytes {
			_ = resp.Body.Close()
			return nil, ErrUnavailable
		}
		resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	}
	return resp, nil
}

func fetchError(ctx context.Context, err error) error {
	if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return errSourceTimeout
	}
	return ErrUnavailable
}

// Client returns an HTTPS-only, no-redirect, TLS 1.3 *http.Client backed by
// t's trusted roots and lifecycle. Requests fail closed with ErrUnavailable
// once t is closed or uninitialized.
func (t *Trust) Client(timeout time.Duration) *http.Client {
	return t.httpClient(max(0, timeout), 0)
}

func (t *Trust) httpClient(timeout time.Duration, maxBytes int64) *http.Client {
	client := &http.Client{
		Transport:     trustTransport{},
		CheckRedirect: httpclient.NoRedirect,
	}
	if t.initialized() && t.ctx.Err() == nil {
		client.Timeout = timeout
		client.Transport = trustTransport{closed: t.ctx.Done(), base: t.transport, maxBytes: maxBytes}
	}
	return client
}
