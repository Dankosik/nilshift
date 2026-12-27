package resend

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	resendapi "github.com/resend/resend-go/v4"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName           = "resend"
	defaultBaseURL         = "https://api.resend.com"
	maxResponseHeaderBytes = 10 << 20
	maxResponseBytes       = 64 << 10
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
	sdk        *resendapi.Client
	httpClient *http.Client
	from       string
	replyTo    string
}

func (Client) String() string { return "[redacted]" }

func (Client) GoString() string { return "resend.Client{[redacted]}" }

func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	baseURL := parseBaseURL(cmp.Or(cfg.BaseURL, defaultBaseURL))
	if baseURL == nil {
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
	httpClient, err := httpclient.New(*baseURL, roots, httpclient.Limits{
		Timeout:                timeout,
		MaxResponseHeaderBytes: maxResponseHeaderBytes,
		MaxResponseBytes:       maxResponseBytes,
	})
	if err != nil {
		return nil, ErrConfig.Field("CAFile", configerr.Invalid)
	}
	sdk := resendapi.NewCustomClient(httpClient, apiKey)
	sdk.BaseURL = baseURL
	return &Client{
		sdk:        sdk,
		httpClient: httpClient,
		from:       cfg.From,
		replyTo:    cfg.ReplyTo,
	}, nil
}

func (c *Client) Timeout() time.Duration {
	if c == nil || c.httpClient == nil {
		return 0
	}
	return c.httpClient.Timeout
}

func (c *Client) CloseIdleConnections() {
	if c != nil && c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

func (c *Client) ApplySenderDefaults(msg mail.Message) mail.Message {
	msg.From = cmp.Or(msg.From, c.from)
	msg.ReplyTo = cmp.Or(msg.ReplyTo, c.replyTo)
	return msg
}

func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.sdk == nil || !msg.ValidDeliveryHeaders() {
		return mail.Receipt{}, mail.ErrPermanent
	}
	if (msg.From != "" && mail.ParseSender(msg.From) == nil) || (msg.ReplyTo != "" && mail.ParseSender(msg.ReplyTo) == nil) {
		return mail.Receipt{}, mail.ErrPermanent
	}
	tags := []resendapi.Tag{{Name: mail.DeliveryIDTag, Value: msg.DeliveryID}}
	if msg.TemplateName != "" {
		tpl := msg.TemplateName
		if msg.TemplateVersion > 0 {
			tpl = fmt.Sprintf("%s_v%d", msg.TemplateName, msg.TemplateVersion)
		}
		tags = append(tags, resendapi.Tag{Name: "template", Value: tpl})
	}
	msg = c.ApplySenderDefaults(msg)
	params := &resendapi.SendEmailRequest{
		From:    msg.From,
		To:      []string{msg.To},
		ReplyTo: msg.ReplyTo,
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

func classifyError(ctx context.Context, err error) error {
	if rl, ok := errors.AsType[*resendapi.RateLimitError](err); ok {
		return providerLimit(ctx, rl)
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
	raw = strings.Trim(raw, " \t")
	if raw == "" {
		return 0
	}
	if strings.Trim(raw, "0123456789") == "" {
		secs, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || secs > math.MaxInt64/uint64(time.Second) {
			return math.MaxInt64
		}
		return time.Duration(secs) * time.Second
	}
	if when, err := http.ParseTime(raw); err == nil {
		return max(0, time.Until(when))
	}
	return 0
}

func parseBaseURL(raw string) *url.URL {
	if !strict.CleanText(raw) || strings.ContainsAny(raw, "?#") {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || !endpoint.ValidURLHost(u) {
		return nil
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/"
	return u
}
