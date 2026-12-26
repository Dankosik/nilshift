package resend

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	resendapi "github.com/resend/resend-go/v4"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName     = "resend"
	defaultBaseURL   = "https://api.resend.com"
	maxResponseBytes = 64 << 10
	maxRetryAfter    = time.Hour
)

var ErrConfig = configerr.New(providerName)

type Config struct {
	BaseURL              string `json:"BaseURL" yaml:"BaseURL"`
	APIKeyFile           string `json:"APIKeyFile" yaml:"APIKeyFile"`
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:"ReplyTo" yaml:"ReplyTo"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

func (Config) String() string { return "[redacted]" }

func (Config) GoString() string { return "resend.Config{[redacted]}" }

func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Client struct {
	sdk       *resendapi.Client
	transport *http.Transport
	from      string
	replyTo   string
	timeout   time.Duration
}

func (Client) String() string { return "[redacted]" }

func (Client) GoString() string { return "resend.Client{[redacted]}" }

func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	baseURL, err := parseBaseURL(cmp.Or(cfg.BaseURL, defaultBaseURL))
	if err != nil {
		return nil, ErrConfig.Field("BaseURL", configerr.Invalid)
	}
	if mail.ParseSender(cfg.From) == nil {
		return nil, ErrConfig.Field("From", configerr.Invalid)
	}
	if cfg.ReplyTo != "" && mail.ParseSender(cfg.ReplyTo) == nil {
		return nil, ErrConfig.Field("ReplyTo", configerr.Invalid)
	}
	timeout, ok := mail.ResolveSendTimeoutMillis(cfg.RequestTimeoutMillis)
	if !ok {
		return nil, ErrConfig.Field("RequestTimeoutMillis", configerr.OutOfRange)
	}
	apiKey, err := secretfile.Read(cfg.APIKeyFile)
	if err != nil {
		return nil, ErrConfig.Field("APIKeyFile", configerr.FileReason(err, secretfile.ErrInvalid))
	}
	if !strict.CleanText(apiKey) {
		return nil, ErrConfig.Field("APIKeyFile", configerr.Invalid)
	}
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, tlsroots.System))
	if err != nil {
		return nil, ErrConfig.Field("CAFile", configerr.FileReason(err, tlsroots.ErrInvalid))
	}
	baseTransport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   min(timeout, 5*time.Second),
		ResponseHeaderTimeout: timeout,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	}
	httpClient := &http.Client{
		Transport:     &noReplayBoundedTransport{base: baseTransport, maxBytes: maxResponseBytes},
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	sdk := resendapi.NewCustomClient(httpClient, apiKey)
	sdk.BaseURL = baseURL
	return &Client{
		sdk:       sdk,
		transport: baseTransport,
		from:      cfg.From,
		replyTo:   cfg.ReplyTo,
		timeout:   timeout,
	}, nil
}

func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

func (c *Client) CloseIdleConnections() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.sdk == nil || !msg.ValidDeliveryHeaders() {
		return mail.Receipt{}, mail.ErrPermanent
	}
	if (msg.From != "" && mail.ParseSender(msg.From) == nil) || (msg.ReplyTo != "" && mail.ParseSender(msg.ReplyTo) == nil) {
		return mail.Receipt{}, mail.ErrPermanent
	}
	tags := []resendapi.Tag{{Name: "delivery_id", Value: msg.DeliveryID}}
	if msg.TemplateName != "" {
		tpl := msg.TemplateName
		if msg.TemplateVersion > 0 {
			tpl = fmt.Sprintf("%s_v%d", msg.TemplateName, msg.TemplateVersion)
		}
		tags = append(tags, resendapi.Tag{Name: "template", Value: tpl})
	}
	params := &resendapi.SendEmailRequest{
		From:    cmp.Or(msg.From, c.from),
		To:      []string{msg.To},
		ReplyTo: cmp.Or(msg.ReplyTo, c.replyTo),
		Subject: msg.Subject,
		Text:    msg.Text,
		Html:    msg.HTML,
		Headers: map[string]string{mail.EntityRefHeader: msg.DeliveryID},
		Tags:    tags,
	}
	sent, err := c.sdk.Emails.SendWithOptions(ctx, params, &resendapi.SendEmailOptions{IdempotencyKey: msg.DeliveryID})
	if err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	receipt := mail.Receipt{Provider: providerName, MessageID: sent.Id}
	if !receipt.Valid() {
		return mail.Receipt{}, mail.ErrRetryable
	}
	return receipt, nil
}

type noReplayBoundedTransport struct {
	base     *http.Transport
	maxBytes int64
}

func (t *noReplayBoundedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.GetBody = nil
	resp, err := t.base.RoundTrip(clone)
	if err != nil {
		return nil, err
	}
	resp.Body = http.MaxBytesReader(nil, resp.Body, t.maxBytes)
	return resp, nil
}

func classifyError(ctx context.Context, err error) error {
	if rl, ok := errors.AsType[*resendapi.RateLimitError](err); ok {
		return &mail.RateLimitError{RetryAfter: parseRetryAfter(rl.RetryAfter)}
	}
	if apiErr, ok := errors.AsType[*resendapi.ResendError](err); ok {
		if apiErr.StatusCode == http.StatusConflict && apiErr.Name == "concurrent_idempotent_requests" {
			return mail.ErrInProgress
		}
		if apiErr.StatusCode == http.StatusRequestTimeout {
			return mail.ErrRetryable
		}
		if apiErr.StatusCode >= http.StatusBadRequest && apiErr.StatusCode < http.StatusInternalServerError {
			return mail.ErrPermanent
		}
		return mail.ErrRetryable
	}
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return mail.ErrRetryable
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(min(secs, int64(maxRetryAfter/time.Second))) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		if d := time.Until(when); d > 0 {
			return min(d, maxRetryAfter)
		}
	}
	return 0
}

func parseBaseURL(raw string) (*url.URL, error) {
	if !strict.CleanText(raw) || strings.ContainsAny(raw, "?#") {
		return nil, ErrConfig
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || !endpoint.ValidURLHost(u) {
		return nil, ErrConfig
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/"
	return u, nil
}
