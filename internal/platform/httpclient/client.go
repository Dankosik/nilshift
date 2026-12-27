package httpclient

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"time"

	"example.com/backend/internal/platform/endpoint"
)

type Limits struct {
	Timeout                time.Duration
	MaxResponseHeaderBytes int64
	MaxResponseBytes       int64
}

func New(baseURL url.URL, roots *x509.CertPool, limits Limits) (*http.Client, error) {
	if roots == nil || roots.Equal(x509.NewCertPool()) {
		return nil, errors.New("missing TLS roots")
	}
	if limits.MaxResponseHeaderBytes <= 0 {
		return nil, errors.New("HTTP limits must be positive")
	}
	base := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: limits.Timeout}).DialContext,
		TLSClientConfig:        &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:      true,
		TLSHandshakeTimeout:    min(limits.Timeout, 5*time.Second),
		ResponseHeaderTimeout:  limits.Timeout,
		IdleConnTimeout:        time.Minute,
		MaxResponseHeaderBytes: limits.MaxResponseHeaderBytes,
	}
	return Restrict(baseURL, base, limits.Timeout, limits.MaxResponseBytes)
}

func Restrict(baseURL url.URL, base http.RoundTripper, timeout time.Duration, maxResponseBytes int64) (*http.Client, error) {
	if !validURL(&baseURL) || baseURL.RawQuery != "" || baseURL.ForceQuery {
		return nil, errors.New("invalid HTTPS base URL")
	}
	if base == nil || timeout <= 0 || maxResponseBytes <= 0 {
		return nil, errors.New("missing transport or invalid HTTP limits")
	}
	return &http.Client{
		Transport:     &transport{base: base, target: address(&baseURL), maxBytes: maxResponseBytes},
		Timeout:       timeout,
		CheckRedirect: NoRedirect,
	}, nil
}

func NoRedirect(next *http.Request, _ []*http.Request) error {
	if next.Body != nil {
		_ = next.Body.Close()
	}
	return http.ErrUseLastResponse
}

func validURL(u *url.URL) bool {
	return endpoint.ValidURLHost(u) && u.Scheme == "https" && u.User == nil && u.Opaque == "" &&
		!u.OmitHost && u.Fragment == "" && u.RawFragment == ""
}

func address(u *url.URL) string {
	return net.JoinHostPort(u.Hostname(), cmp.Or(u.Port(), "443"))
}

type transport struct {
	base     http.RoundTripper
	target   string
	maxBytes int64
}

func (t *transport) allows(r *http.Request) bool {
	if !validURL(r.URL) || address(r.URL) != t.target {
		return false
	}
	if r.Host == "" || r.Host == r.URL.Host {
		return true
	}
	host := &url.URL{Host: r.Host}
	return endpoint.ValidURLHost(host) && address(host) == t.target
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !t.allows(req) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("HTTP destination not allowed")
	}
	if req.GetBody != nil {
		req = req.Clone(req.Context())
		req.GetBody = nil
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	return resp, nil
}

func (t *transport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
