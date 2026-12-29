package httpclient

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/service/strict"
)

var errBaseURL = errors.New("invalid HTTPS base URL")

func ParseBaseURL(raw string) (*url.URL, error) {
	if strings.ContainsAny(raw, "?#") || !strict.CleanText(raw) {
		return nil, errBaseURL
	}
	u, err := url.Parse(raw)
	if err != nil || !validBaseURL(u) {
		return nil, errBaseURL
	}
	return u, nil
}

func validBaseURL(u *url.URL) bool {
	return validURL(u) && endpoint.ValidURLHost(u) && u.RawQuery == "" && !u.ForceQuery
}

func validURL(u *url.URL) bool {
	return u != nil && u.Scheme == "https" && u.User == nil && u.Opaque == "" &&
		!u.OmitHost && u.Fragment == "" && u.RawFragment == ""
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
		return nil, errBaseURL
	}
	if base == nil {
		return nil, errors.New("missing HTTP transport")
	}
	target := net.JoinHostPort(baseURL.Hostname(), cmp.Or(baseURL.Port(), "443"))
	return &transport{base: base, target: target, maxBytes: maxBytes}, nil
}

func NoRedirect(next *http.Request, _ []*http.Request) error {
	closeBody(next.Body)
	return http.ErrUseLastResponse
}

func closeBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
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
		closeBody(req.Body)
		return nil, errors.New("HTTP destination not allowed")
	}
	resp, err := RoundTripHTTPS(t.base, req)
	if err != nil {
		return nil, err
	}
	if resp.Body != nil && t.maxBytes > 0 {
		resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	}
	return resp, nil
}

func RoundTripHTTPS(base http.RoundTripper, req *http.Request) (*http.Response, error) {
	if !validURL(req.URL) || !endpoint.ValidURLHost(req.URL) {
		closeBody(req.Body)
		return nil, errBaseURL
	}
	if req.GetBody != nil {
		out := *req
		out.GetBody = nil
		req = &out
	}
	resp, err := base.RoundTrip(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusSwitchingProtocols {
		closeBody(resp.Body)
		return nil, errors.New("unexpected HTTP protocol switch")
	}
	return resp, nil
}

func (t *transport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
