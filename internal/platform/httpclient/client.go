package httpclient

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"example.com/backend/internal/platform/internal/httpscheck"
	"example.com/backend/internal/platform/service/strict"
)

func ParseBaseURL(raw string) (*url.URL, error) {
	if strings.ContainsAny(raw, "?#") || !strict.CleanText(raw) {
		return nil, httpscheck.ErrURL
	}
	u, err := url.Parse(raw)
	if err != nil || !validBaseURL(u) {
		return nil, httpscheck.ErrURL
	}
	return u, nil
}

func validBaseURL(u *url.URL) bool {
	return httpscheck.ValidURL(u) && u.RawQuery == "" && !u.ForceQuery
}

type Limits struct {
	Timeout          time.Duration
	MaxResponseBytes int64
}

func New(baseURL url.URL, roots *x509.CertPool, limits Limits) (*http.Client, error) {
	if roots == nil || roots.Equal(x509.NewCertPool()) {
		return nil, errors.New("missing TLS roots")
	}
	base := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: limits.Timeout}).DialContext,
		TLSClientConfig:       &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:     true,
		HTTP2:                 &http.HTTP2Config{WriteByteTimeout: limits.Timeout},
		TLSHandshakeTimeout:   min(limits.Timeout, 5*time.Second),
		ResponseHeaderTimeout: limits.Timeout,
		IdleConnTimeout:       time.Minute,
	}
	return Restrict(baseURL, base, limits)
}

func Restrict(baseURL url.URL, base http.RoundTripper, limits Limits) (*http.Client, error) {
	if limits.Timeout <= 0 || limits.MaxResponseBytes <= 0 {
		return nil, errors.New("missing transport or invalid HTTP limits")
	}
	pinned, err := pinOrigin(baseURL, base, limits.MaxResponseBytes)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport:     pinned,
		Timeout:       limits.Timeout,
		CheckRedirect: NoRedirect,
	}, nil
}

func StreamingTransport(baseURL url.URL, base http.RoundTripper) (http.RoundTripper, error) {
	return pinOrigin(baseURL, base, 0)
}

func pinOrigin(baseURL url.URL, base http.RoundTripper, maxBytes int64) (http.RoundTripper, error) {
	if !validBaseURL(&baseURL) {
		return nil, httpscheck.ErrURL
	}
	if base == nil {
		return nil, errors.New("missing HTTP transport")
	}
	target := net.JoinHostPort(baseURL.Hostname(), cmp.Or(baseURL.Port(), "443"))
	return &transport{base: base, target: target, maxBytes: maxBytes}, nil
}

func NoRedirect(next *http.Request, _ []*http.Request) error {
	httpscheck.CloseBody(next.Body)
	return http.ErrUseLastResponse
}

type transport struct {
	base     http.RoundTripper
	target   string
	maxBytes int64
}

func (t *transport) matchesHost(host string) bool {
	return host == t.target || host+":443" == t.target
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil || !t.matchesHost(req.URL.Host) || (req.Host != "" && !t.matchesHost(req.Host)) {
		httpscheck.CloseBody(req.Body)
		return nil, errors.New("HTTP destination not allowed")
	}
	resp, err := httpscheck.RoundTrip(t.base, req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil && t.maxBytes > 0 {
		resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	}
	return resp, nil
}

func (t *transport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
