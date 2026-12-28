package providerhttp

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"time"

	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/tlsroots"
)

type Config struct {
	BaseURL          string `yaml:"BaseURL"`
	CAFile           string `yaml:"CAFile"`
	TimeoutMillis    int64  `yaml:"TimeoutMillis"`
	MaxResponseBytes int64  `yaml:"MaxResponseBytes"`
}

func (Config) String() string       { return "[redacted]" }
func (Config) GoString() string     { return "providerhttp.Config{[redacted]}" }
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Endpoint struct {
	BaseURL url.URL
	client  *http.Client
}

func (Endpoint) String() string       { return "[redacted]" }
func (Endpoint) GoString() string     { return "providerhttp.Endpoint{[redacted]}" }
func (Endpoint) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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
		issue := component.Field("CAFile", configerr.FileReason(err, tlsroots.ErrInvalid))
		return nil, fmt.Errorf("%w: %w", issue, err)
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
	return &Endpoint{BaseURL: *base, client: client}, nil
}

func (e Endpoint) Client() *http.Client { return e.client }

var ErrUnavailable = errors.New("provider response unavailable")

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
