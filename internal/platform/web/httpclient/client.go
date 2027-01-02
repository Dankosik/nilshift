// Package httpclient provides a Layer 1 origin-pinned, fail-closed outbound
// HTTPS client and transport.
//
// Clients enforce HTTPS, explicit non-empty TLS trust roots, disabled
// environment proxies, disabled redirects (NoRedirect), request host/authority
// matching against the pinned origin (blocking SSRF and Host-header overrides),
// timeouts, and bounded response body sizes.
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

const (
	defaultHTTPSPort       = "443"
	maxTLSHandshakeTimeout = 5 * time.Second
	idleConnTimeout        = time.Minute
)

var (
	errMissingRoots     = errors.New("missing TLS roots")
	errInvalidLimits    = errors.New("invalid HTTP limits")
	errMissingTransport = errors.New("missing HTTP transport")
	errDestination      = errors.New("HTTP destination not allowed")
)

// ParseBaseURL strictly parses raw as an HTTPS base URL containing no query
// string, fragment, userinfo, control characters, or invalid URL host.
// Returns a redacted error without disclosing raw on invalid input.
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

// Limits defines the total request timeout and response-body byte ceiling for
// New and Restrict. Both fields must be positive.
type Limits struct {
	// Timeout sets http.Client.Timeout in both New and Restrict. In New, it
	// also bounds dialing, TLS handshake (capped at 5 s), response headers,
	// and HTTP/2 write stalls; Restrict leaves transport-level timeouts to
	// the caller-supplied base RoundTripper.
	Timeout time.Duration
	// MaxResponseBytes caps each response body via http.MaxBytesReader.
	MaxResponseBytes int64
}

func (l Limits) valid() bool {
	return l.Timeout > 0 && l.MaxResponseBytes > 0
}

// New constructs an origin-pinned HTTPS *http.Client for baseURL using TLS
// 1.2+, HTTP/2, disabled environment proxies, a defensive clone of roots,
// limits, and NoRedirect. Fails closed if roots is nil/empty, baseURL is
// invalid, or limits are non-positive. Callers own closing idle connections
// when the client is retired.
func New(baseURL url.URL, roots *x509.CertPool, limits Limits) (*http.Client, error) {
	if roots == nil || roots.Equal(x509.NewCertPool()) {
		return nil, errMissingRoots
	}
	if !limits.valid() {
		return nil, errInvalidLimits
	}
	target, err := originTarget(baseURL)
	if err != nil {
		return nil, err
	}
	base := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: limits.Timeout}).DialContext,
		TLSClientConfig:       &tls.Config{RootCAs: roots.Clone(), MinVersion: tls.VersionTLS12},
		ForceAttemptHTTP2:     true,
		HTTP2:                 &http.HTTP2Config{WriteByteTimeout: limits.Timeout},
		TLSHandshakeTimeout:   min(limits.Timeout, maxTLSHandshakeTimeout),
		ResponseHeaderTimeout: limits.Timeout,
		IdleConnTimeout:       idleConnTimeout,
	}
	return newClient(&transport{base: base, target: target, maxBytes: limits.MaxResponseBytes}, limits.Timeout), nil
}

// Restrict wraps base in origin-pinning enforcement for baseURL, response-body
// byte limiting (limits.MaxResponseBytes), timeout (limits.Timeout), and
// NoRedirect. Requests whose URL.Host or explicit Host header do not match
// baseURL fail without dialing.
func Restrict(baseURL url.URL, base http.RoundTripper, limits Limits) (*http.Client, error) {
	if !limits.valid() {
		return nil, errInvalidLimits
	}
	pinned, err := pinOrigin(baseURL, base, limits.MaxResponseBytes)
	if err != nil {
		return nil, err
	}
	return newClient(pinned, limits.Timeout), nil
}

// StreamingTransport wraps base in HTTPS origin-pinning enforcement for
// baseURL without imposing a response byte ceiling. Callers remain responsible
// for bounding stream reads and disabling redirects (for example with NoRedirect).
func StreamingTransport(baseURL url.URL, base http.RoundTripper) (http.RoundTripper, error) {
	return pinOrigin(baseURL, base, 0)
}

// NoRedirect is an http.Client.CheckRedirect policy that closes any redirected
// request body and returns http.ErrUseLastResponse so redirects are never
// followed automatically.
func NoRedirect(next *http.Request, _ []*http.Request) error {
	if next != nil {
		httpscheck.CloseBody(next.Body)
	}
	return http.ErrUseLastResponse
}

func validBaseURL(u *url.URL) bool {
	return httpscheck.ValidURL(u) && u.RawQuery == "" && !u.ForceQuery
}

func originTarget(baseURL url.URL) (string, error) {
	if !validBaseURL(&baseURL) {
		return "", httpscheck.ErrURL
	}
	return net.JoinHostPort(baseURL.Hostname(), cmp.Or(baseURL.Port(), defaultHTTPSPort)), nil
}

func pinOrigin(baseURL url.URL, base http.RoundTripper, maxBytes int64) (http.RoundTripper, error) {
	target, err := originTarget(baseURL)
	if err != nil {
		return nil, err
	}
	if base == nil {
		return nil, errMissingTransport
	}
	return &transport{base: base, target: target, maxBytes: maxBytes}, nil
}

func newClient(rt http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport:     rt,
		Timeout:       timeout,
		CheckRedirect: NoRedirect,
	}
}

type transport struct {
	base     http.RoundTripper
	target   string
	maxBytes int64
}

func (t *transport) matchesHost(host string) bool {
	return host == t.target || host+":"+defaultHTTPSPort == t.target
}

func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errDestination
	}
	if req.URL == nil || !t.matchesHost(req.URL.Host) || (req.Host != "" && !t.matchesHost(req.Host)) {
		httpscheck.CloseBody(req.Body)
		return nil, errDestination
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
