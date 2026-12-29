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
	return Restrict(baseURL, base, limits.Timeout, limits.MaxResponseBytes)
}

func Restrict(baseURL url.URL, base http.RoundTripper, timeout time.Duration, maxResponseBytes int64) (*http.Client, error) {
	if !validBaseURL(&baseURL) {
		return nil, errBaseURL
	}
	if base == nil || timeout <= 0 || maxResponseBytes <= 0 {
		return nil, errors.New("missing transport or invalid HTTP limits")
	}
	target := net.JoinHostPort(baseURL.Hostname(), cmp.Or(baseURL.Port(), "443"))
	return &http.Client{
		Transport:     &transport{base: base, target: target, maxBytes: maxResponseBytes},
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
	return u != nil && u.Scheme == "https" && u.User == nil && u.Opaque == "" &&
		!u.OmitHost && u.Fragment == "" && u.RawFragment == ""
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
	if !validURL(req.URL) || !t.matchesHost(req.URL.Host) || req.Host != "" && !t.matchesHost(req.Host) {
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
	if resp.StatusCode == http.StatusSwitchingProtocols {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, errors.New("unexpected HTTP protocol switch")
	}
	if resp.Body != nil {
		resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	}
	return resp, nil
}

func (t *transport) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}
