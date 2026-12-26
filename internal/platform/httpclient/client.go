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
	if !validURL(&baseURL) || baseURL.RawQuery != "" || baseURL.ForceQuery {
		return nil, errors.New("invalid HTTPS base URL")
	}
	if roots == nil || roots.Equal(x509.NewCertPool()) {
		return nil, errors.New("missing TLS roots")
	}
	if limits.Timeout <= 0 || limits.MaxResponseHeaderBytes <= 0 || limits.MaxResponseBytes <= 0 {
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
	return &http.Client{
		Transport: &transport{base: base, target: address(&baseURL), maxBytes: limits.MaxResponseBytes},
		Timeout:   limits.Timeout,
		CheckRedirect: func(next *http.Request, _ []*http.Request) error {
			if next.Body != nil {
				_ = next.Body.Close()
			}
			return http.ErrUseLastResponse
		},
	}, nil
}

func validURL(u *url.URL) bool {
	return endpoint.ValidURLHost(u) && u.Scheme == "https" && u.User == nil && u.Opaque == "" &&
		!u.OmitHost && u.Fragment == "" && u.RawFragment == ""
}

func address(u *url.URL) string {
	return net.JoinHostPort(u.Hostname(), cmp.Or(u.Port(), "443"))
}

type transport struct {
	base     *http.Transport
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
	t.base.CloseIdleConnections()
}
