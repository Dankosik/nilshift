package identity

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"time"

	"example.com/backend/internal/platform/httpclient"
)

func newTrustTransport(roots *x509.CertPool, timeout time.Duration) *http.Transport {
	return &http.Transport{
		DialContext:           (&net.Dialer{Timeout: timeout}).DialContext,
		TLSHandshakeTimeout:   timeout,
		ResponseHeaderTimeout: timeout,
		TLSClientConfig:       &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS13},
		Proxy:                 nil,
		MaxIdleConnsPerHost:   8,
		MaxIdleConns:          16,
		IdleConnTimeout:       90 * time.Second,
	}
}

type trustTransport struct {
	ctx      context.Context //nolint:containedctx // Trust lifecycle context checked during RoundTrip
	base     *http.Transport
	maxBytes int64
}

func (t trustTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.ctx == nil || t.ctx.Err() != nil {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, ErrUnavailable
	}
	resp, err := httpclient.RoundTripHTTPS(t.base, r)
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
	if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() || ctx.Err() == context.DeadlineExceeded {
		return errSourceTimeout
	}
	return ErrUnavailable
}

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
		client.Transport = trustTransport{ctx: t.ctx, base: t.transport, maxBytes: maxBytes}
	}
	return client
}
