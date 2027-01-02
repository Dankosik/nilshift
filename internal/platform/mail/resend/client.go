// Package resend provides an idempotent, bounded HTTPS client for sending
// transactional emails through the Resend API with rate-limit and quota
// classification.
package resend

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	resendapi "github.com/resend/resend-go/v4"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/httpclient"
)

const (
	// ProviderName is the provider identifier stored in mail.Receipt records.
	ProviderName = "resend"
	// IdempotencyWindow is Resend's 24-hour idempotency key retention window.
	IdempotencyWindow = 24 * time.Hour

	defaultBaseURL   = "https://api.resend.com"
	maxResponseBytes = 64 << 10

	apiErrConcurrentIdempotent = "concurrent_idempotent_requests"
	apiErrInvalidIdempotent    = "invalid_idempotent_request"
	apiErrRateLimit            = "rate_limit_exceeded"
	apiErrDailyQuota           = "daily_quota_exceeded"
	apiErrMonthlyQuota         = "monthly_quota_exceeded"
)

// ErrConfig categorizes invalid Resend client configuration fields and files.
var ErrConfig = configerr.New(ProviderName)

// Config holds Resend API endpoint, API key file, TLS root, sender defaults,
// and timeout settings. Its formatted and logged representations are redacted.
type Config struct {
	// BaseURL overrides the HTTPS API base URL; empty defaults to https://api.resend.com.
	BaseURL string `json:"BaseURL" yaml:"BaseURL"`
	// APIKeyFile points to the secret file containing the Resend API key.
	APIKeyFile string `json:"APIKeyFile" yaml:"APIKeyFile"`
	// CAFile optionally overrides system TLS trust roots.
	CAFile  string `json:"CAFile" yaml:"CAFile"`
	From    string `json:"From" yaml:"From"`
	ReplyTo string `json:"ReplyTo" yaml:"ReplyTo"`
	// RequestTimeoutMillis sets per-send timeout; 0 uses mail.DefaultSendTimeout.
	RequestTimeoutMillis int64 `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

// String redacts Config when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config in %#v formatting.
func (Config) GoString() string { return "resend.Config{[redacted]}" }

// LogValue redacts Config in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Client sends emails via the Resend HTTPS API with 64 KiB response bounds and
// Idempotency-Key deduplication. Call CloseIdleConnections on shutdown. Its
// formatted and logged representations are redacted.
type Client struct {
	sdk        *resendapi.Client
	httpClient *http.Client
	from       string
	replyTo    string
}

// String redacts Client when formatted.
func (Client) String() string { return "[redacted]" }

// GoString redacts Client in %#v formatting.
func (Client) GoString() string { return "resend.Client{[redacted]}" }

// LogValue redacts Client in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg, reads APIKeyFile and TLS roots, and constructs a pinned
// HTTPS Resend Client.
func New(cfg Config) (*Client, error) {
	raw := strings.TrimRight(cmp.Or(cfg.BaseURL, defaultBaseURL), "/") + "/"
	baseURL, err := httpclient.ParseBaseURL(raw)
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
		return nil, ErrConfig.File("APIKeyFile", err, secretfile.ErrInvalid)
	}
	if !strict.CleanText(apiKey) {
		return nil, ErrConfig.Field("APIKeyFile", configerr.Invalid)
	}
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, tlsroots.System))
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	httpClient, err := httpclient.New(*baseURL, roots, httpclient.Limits{
		Timeout:          timeout,
		MaxResponseBytes: maxResponseBytes,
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

// Timeout returns the configured HTTP request timeout, or 0 for an
// uninitialized Client.
func (c *Client) Timeout() time.Duration {
	if c == nil || c.httpClient == nil {
		return 0
	}
	return c.httpClient.Timeout
}

// CloseIdleConnections closes idle HTTP connections held by c.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

// ApplySenderDefaults fills empty From and ReplyTo fields on msg with c's
// configured defaults. It returns msg unchanged when c is nil.
func (c *Client) ApplySenderDefaults(msg mail.Message) mail.Message {
	if c == nil {
		return msg
	}
	msg.From = cmp.Or(msg.From, c.from)
	msg.ReplyTo = cmp.Or(msg.ReplyTo, c.replyTo)
	return msg
}

// Send submits msg to Resend with Idempotency-Key and X-Entity-Ref-ID set to
// msg.DeliveryID, plus delivery_id and template tags. It classifies HTTP 429
// rate/daily/monthly quota errors as *mail.RateLimitError, 409
// concurrent_idempotent_requests as mail.ErrInProgress, 409
// invalid_idempotent_request and other 4xx as mail.ErrPermanent, and
// 408/5xx/transport errors or invalid returned IDs as mail.ErrRetryable.
func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.sdk == nil {
		return mail.Receipt{}, mail.ErrPermanent
	}
	msg = c.ApplySenderDefaults(msg)
	if !validMessage(msg) {
		return mail.Receipt{}, mail.ErrPermanent
	}
	started := time.Now()
	sent, err := c.sdk.Emails.SendWithOptions(ctx, sendRequest(msg), &resendapi.SendEmailOptions{
		IdempotencyKey: msg.DeliveryID,
	})
	if err != nil {
		return mail.Receipt{}, classifyError(ctx, err, started)
	}
	if sent == nil || !mail.ValidResendEmailID(sent.Id) {
		return mail.Receipt{}, mail.ErrRetryable
	}
	return mail.Receipt{Provider: ProviderName, MessageID: sent.Id}, nil
}

func validMessage(msg mail.Message) bool {
	return msg.ValidDeliveryHeaders() && msg.ValidUTF8Bodies() &&
		mail.ParseSender(msg.From) != nil &&
		(msg.ReplyTo == "" || mail.ParseSender(msg.ReplyTo) != nil)
}

func sendRequest(msg mail.Message) *resendapi.SendEmailRequest {
	return &resendapi.SendEmailRequest{
		From:    msg.From,
		To:      []string{msg.To},
		ReplyTo: msg.ReplyTo,
		Subject: msg.Subject,
		Text:    msg.Text,
		Html:    msg.HTML,
		Headers: map[string]string{mail.EntityRefHeader: msg.DeliveryID},
		Tags:    messageTags(msg),
	}
}

func messageTags(msg mail.Message) []resendapi.Tag {
	tags := []resendapi.Tag{{Name: mail.DeliveryIDTag, Value: msg.DeliveryID}}
	if msg.TemplateName == "" {
		return tags
	}
	name := msg.TemplateName
	if msg.TemplateVersion > 0 {
		name = fmt.Sprintf("%s_v%d", name, msg.TemplateVersion)
	}
	return append(tags, resendapi.Tag{Name: "template", Value: name})
}

func classifyError(ctx context.Context, err error, started time.Time) error {
	if rl, ok := errors.AsType[*resendapi.RateLimitError](err); ok {
		return handleRateLimit(ctx, rl, started)
	}
	if apiErr, ok := errors.AsType[*resendapi.ResendError](err); ok {
		return classifyAPIError(apiErr)
	}
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	return mail.ErrRetryable
}

func classifyAPIError(err *resendapi.ResendError) error {
	switch {
	case err.StatusCode == http.StatusConflict:
		return classifyConflict(err.Name)
	case err.StatusCode == http.StatusRequestTimeout,
		err.StatusCode < http.StatusBadRequest,
		err.StatusCode >= http.StatusInternalServerError:
		return mail.ErrRetryable
	default:
		return mail.ErrPermanent
	}
}

func classifyConflict(name string) error {
	switch name {
	case apiErrConcurrentIdempotent:
		return mail.ErrInProgress
	case apiErrInvalidIdempotent:
		return mail.ErrPermanent
	default:
		return mail.ErrRetryable
	}
}
