// Package providerhttp provides a Layer 2 redacted, origin-pinned outbound
// HTTPS client helper attached to *proc.Scope for external SaaS/provider APIs.
//
// Both Config and Endpoint redact themselves in String, GoString, and
// slog.LogValuer formatting so endpoint URLs and settings never leak into logs.
package providerhttp

import (
	"cmp"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"time"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/httpclient"
)

// Config configures an outbound HTTPS provider endpoint attached by Attach.
// All fields are required; the zero value fails Attach.
type Config struct {
	// BaseURL is the strict HTTPS origin URL parsed by httpclient.ParseBaseURL.
	BaseURL string `yaml:"BaseURL"`
	// CAFile is a PEM CA bundle path or tlsroots.System.
	CAFile string `yaml:"CAFile"`
	// TimeoutMillis is the per-request timeout in milliseconds; must be positive
	// and representable as time.Duration.
	TimeoutMillis int64 `yaml:"TimeoutMillis"`
	// MaxResponseBytes caps response body reads in bytes; must be positive.
	MaxResponseBytes int64 `yaml:"MaxResponseBytes"`
}

// String returns a redacted placeholder so provider settings never leak in text formatting.
func (Config) String() string { return "[redacted]" }

// GoString returns a redacted placeholder for %#v formatting.
func (Config) GoString() string { return "providerhttp.Config{[redacted]}" }

// LogValue returns a redacted slog.Value so Config never logs raw URLs or paths.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Endpoint holds a validated base URL and origin-pinned *http.Client whose idle
// connections are released by the *proc.Scope passed to Attach.
type Endpoint struct {
	baseURL url.URL
	client  *http.Client
}

// String returns a redacted placeholder so endpoint URLs never leak in text formatting.
func (Endpoint) String() string { return "[redacted]" }

// GoString returns a redacted placeholder for %#v formatting.
func (Endpoint) GoString() string { return "providerhttp.Endpoint{[redacted]}" }

// LogValue returns a redacted slog.Value so Endpoint never logs raw URLs.
func (Endpoint) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Attach validates cfg under component, loads CA roots via tlsroots.Load,
// creates an origin-pinned httpclient.New client, and registers
// client.CloseIdleConnections on life via OwnClose.
func Attach(life *proc.Scope, cfg Config, component configerr.ComponentError) (*Endpoint, error) {
	base, err := httpclient.ParseBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, component.Field("BaseURL", configerr.Invalid)
	}
	if cfg.TimeoutMillis <= 0 || cfg.TimeoutMillis > math.MaxInt64/int64(time.Millisecond) {
		return nil, component.Field("TimeoutMillis", configerr.OutOfRange)
	}
	if cfg.MaxResponseBytes <= 0 {
		return nil, component.Field("MaxResponseBytes", configerr.OutOfRange)
	}
	if cfg.CAFile == "" {
		return nil, component.Field("CAFile", configerr.Required)
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, component.File("CAFile", err, tlsroots.ErrInvalid)
	}
	client, err := httpclient.New(*base, roots, httpclient.Limits{
		Timeout:          time.Duration(cfg.TimeoutMillis) * time.Millisecond,
		MaxResponseBytes: cfg.MaxResponseBytes,
	})
	if err != nil {
		return nil, component.Field("CAFile", configerr.Invalid)
	}
	if err := life.OwnClose(client.CloseIdleConnections); err != nil {
		return nil, err
	}
	return &Endpoint{baseURL: *base, client: client}, nil
}

// URL returns a pointer to a copy of the endpoint's validated base URL.
func (e Endpoint) URL() *url.URL { return &e.baseURL }

// Client returns the origin-pinned, redirect-disabled *http.Client owned by e.
func (e Endpoint) Client() *http.Client { return e.client }

// ErrUnavailable is returned by Endpoint.Read when a provider request or body
// read fails and req.Context().Err() is nil.
var ErrUnavailable = errors.New("provider response unavailable")

// Read sends req through e's restricted client, reads and closes the bounded
// response body, and returns the HTTP status code and body bytes.
//
// Returns configerr.ErrAssembly if e or req is uninitialized; on transport or
// read failure returns req.Context().Err() when canceled/expired or
// ErrUnavailable otherwise (redacting low-level network details).
func (e Endpoint) Read(req *http.Request) (int, []byte, error) {
	if e.client == nil || req == nil {
		return 0, nil, configerr.ErrAssembly
	}
	resp, err := e.client.Do(req) //nolint:gosec // G704: the restricted transport checks the configured origin and request authority before dialing.
	if err != nil {
		return 0, nil, cmp.Or(req.Context().Err(), ErrUnavailable)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil || req.Context().Err() != nil {
		return 0, nil, cmp.Or(req.Context().Err(), ErrUnavailable)
	}
	return resp.StatusCode, body, nil
}
