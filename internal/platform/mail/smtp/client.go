// Package smtp provides a mandatory-TLS SMTP mail sender supporting STARTTLS
// (default port 587) and implicit TLS (default port 465) with redacted
// credentials and structured provider error classification.
package smtp

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	netmail "net/mail"
	"net/textproto"
	"strings"
	"time"
	"unicode"

	gomail "github.com/wneessen/go-mail"
	"golang.org/x/net/idna"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/ctxerr"
	"example.com/backend/internal/platform/service/endpoint"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlsroots"
)

const (
	providerName        = "smtp"
	defaultSTARTTLSPort = 587
	defaultImplicitPort = 465
	maxPort             = 65535
	smtpAuthRequired    = 530
	smtpAuthFailed      = 535
	// ErrAuthentication indicates SMTP rejected authentication or required auth (535/530).
	ErrAuthentication = reason.ErrSMTPAuth
)

// ErrConfig categorizes invalid SMTP configuration fields and files.
var ErrConfig = configerr.New(providerName)

// Config holds SMTP server, TLS, sender, and optional auth settings. Its
// formatted and logged representations are redacted.
type Config struct {
	Host string `json:"Host" yaml:"Host"`
	// Port defaults to 587 for STARTTLS or 465 when ImplicitTLS is true.
	Port int `json:"Port" yaml:"Port"`
	// Username and PasswordFile must either both be set or both be empty.
	Username     string `json:"Username" yaml:"Username"`
	PasswordFile string `json:"PasswordFile" yaml:"PasswordFile"`
	// CAFile optionally overrides system TLS trust roots; TLS 1.2+ is mandatory.
	CAFile  string `json:"CAFile" yaml:"CAFile"`
	From    string `json:"From" yaml:"From"`
	ReplyTo string `json:"ReplyTo" yaml:"ReplyTo"`
	// ImplicitTLS wraps the TCP connection in TLS immediately (SMTPS) instead of requiring STARTTLS.
	ImplicitTLS bool `json:"ImplicitTLS" yaml:"ImplicitTLS"`
	// RequestTimeoutMillis sets per-send timeout; 0 uses mail.DefaultSendTimeout.
	RequestTimeoutMillis int64 `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

// String redacts Config when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config in %#v formatting.
func (Config) GoString() string { return "smtp.Config{[redacted]}" }

// LogValue redacts Config in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Client sends emails over TLS-protected SMTP connections. Its formatted and
// logged representations are redacted.
type Client struct {
	client  *gomail.Client
	from    *sender
	replyTo *netmail.Address
	timeout time.Duration
}

type bindSocketKey struct{}

func bindSocketCancellation(ctx context.Context) (context.Context, func()) {
	var stop func() bool
	dialCtx := context.WithValue(ctx, bindSocketKey{}, func(conn net.Conn) {
		if stop != nil {
			stop()
		}
		stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
	})
	return dialCtx, func() {
		if stop != nil {
			stop()
		}
	}
}

func dialSMTP(config *tls.Config, implicit bool) gomail.DialContextFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		bind, ok := ctx.Value(bindSocketKey{}).(func(net.Conn))
		if !ok {
			return nil, ErrConfig
		}
		conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		bind(conn)
		if implicit {
			return tls.Client(conn, config), nil
		}
		return conn, nil
	}
}

// String redacts Client when formatted.
func (Client) String() string { return "[redacted]" }

// GoString redacts Client in %#v formatting.
func (Client) GoString() string { return "smtp.Client{[redacted]}" }

// LogValue redacts Client in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg, loads TLS roots and optional password file, and constructs
// a mandatory-TLS SMTP Client. Plaintext delivery is never permitted.
func New(cfg Config) (*Client, error) {
	if !endpoint.ValidTargetHost(cfg.Host) {
		return nil, ErrConfig.Field("Host", configerr.Invalid)
	}
	if cfg.Port < 0 || cfg.Port > maxPort {
		return nil, ErrConfig.Field("Port", configerr.OutOfRange)
	}
	if cfg.Username == "" && cfg.PasswordFile != "" {
		return nil, ErrConfig.Field("Username", configerr.Required)
	}
	if cfg.Username != "" && cfg.PasswordFile == "" {
		return nil, ErrConfig.Field("PasswordFile", configerr.Required)
	}
	if !strict.CleanText(cfg.Username) {
		return nil, ErrConfig.Field("Username", configerr.Invalid)
	}
	from := parseFrom(cfg.From)
	if from == nil || strict.CanonicalUUIDLen+1+len(from.domain) > mail.MaxMessageIDBytes {
		return nil, ErrConfig.Field("From", configerr.Invalid)
	}
	replyTo := mail.ParseSender(cfg.ReplyTo)
	if cfg.ReplyTo != "" && replyTo == nil {
		return nil, ErrConfig.Field("ReplyTo", configerr.Invalid)
	}
	timeout, ok := mail.ResolveSendTimeoutMillis(cfg.RequestTimeoutMillis)
	if !ok {
		return nil, ErrConfig.Field("RequestTimeoutMillis", configerr.OutOfRange)
	}
	client, err := cfg.transport(timeout)
	if err != nil {
		return nil, err
	}
	return &Client{client: client, from: from, replyTo: replyTo, timeout: timeout}, nil
}

func (cfg Config) transport(timeout time.Duration) (*gomail.Client, error) {
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, tlsroots.System))
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.Host, RootCAs: roots}
	defaultPort, policy := defaultSTARTTLSPort, gomail.TLSMandatory
	if cfg.ImplicitTLS {
		defaultPort, policy = defaultImplicitPort, gomail.TLSOpportunistic
	}
	opts := []gomail.Option{
		gomail.WithPort(cmp.Or(cfg.Port, defaultPort)),
		gomail.WithTimeout(timeout),
		gomail.WithDialContextFunc(dialSMTP(tlsConfig, cfg.ImplicitTLS)),
		gomail.WithTLSConfig(tlsConfig),
		gomail.WithTLSPolicy(policy),
		gomail.WithoutNoop(),
		gomail.WithoutRset(),
	}
	if cfg.Username != "" {
		pass, err := secretfile.Read(cfg.PasswordFile)
		if err != nil {
			return nil, ErrConfig.File("PasswordFile", err, secretfile.ErrInvalid)
		}
		if !strict.CleanText(pass) {
			return nil, ErrConfig.Field("PasswordFile", configerr.Invalid)
		}
		opts = append(opts,
			gomail.WithSMTPAuth(gomail.SMTPAuthAutoDiscover),
			gomail.WithUsername(cfg.Username),
			gomail.WithPassword(pass),
		)
	}
	mc, err := gomail.NewClient(cfg.Host, opts...)
	if err != nil {
		return nil, fmt.Errorf("create SMTP client: %w", ErrConfig)
	}
	return mc, nil
}

// Timeout returns the configured per-attempt SMTP send timeout.
func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

// Send transmits msg over a fresh TLS-protected SMTP session with Message-ID
// "<DeliveryID>@<domain>" and X-Entity-Ref-ID set to DeliveryID. Non-ASCII
// envelope addresses fail with mail.ErrPermanent unless the server advertises
// SMTPUTF8. Auth failures (530/535) return ErrAuthentication, permanent 5xx
// returns mail.ErrPermanent, and transient/ambiguous failures return
// mail.ErrRetryable (joining context.Canceled if canceled while closing DATA).
func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.client == nil {
		return mail.Receipt{}, mail.ErrPermanent
	}
	m, receipt := c.buildMIME(msg)
	if m == nil {
		return mail.Receipt{}, mail.ErrPermanent
	}
	sendCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	dialCtx, unbind := bindSocketCancellation(sendCtx)
	defer unbind()
	session, err := c.client.DialToSMTPClientWithContext(dialCtx)
	if err != nil {
		return mail.Receipt{}, classifyDialError(ctx, err)
	}
	defer func() { _ = c.client.CloseWithSMTPClient(session) }()
	if sendCtx.Err() != nil {
		if err := ctx.Err(); err != nil {
			return mail.Receipt{}, err
		}
		return mail.Receipt{}, mail.ErrRetryable
	}
	if supported, _ := session.Extension("SMTPUTF8"); !supported && requiresSMTPUTF8(m) {
		return mail.Receipt{}, mail.ErrPermanent
	}
	if err := c.client.SendWithSMTPClient(session, m); err != nil {
		return mail.Receipt{}, classifySendError(ctx, err)
	}
	return receipt, nil
}

type sender struct {
	address netmail.Address
	domain  string
}

func parseFrom(raw string) *sender {
	from := mail.ParseSender(raw)
	if from == nil {
		return nil
	}
	local, domain, _ := strings.CutLast(from.Address, "@")
	if hasNonASCII(domain) {
		var err error
		domain, err = idna.Lookup.ToASCII(domain)
		if err != nil || domain == "" {
			return nil
		}
		from.Address = local + "@" + domain
	}
	return &sender{address: *from, domain: domain}
}

func hasNonASCII(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return r > unicode.MaxASCII })
}

func requiresSMTPUTF8(m *gomail.Msg) bool {
	for _, field := range []gomail.AddrHeader{gomail.HeaderFrom, gomail.HeaderTo, gomail.HeaderReplyTo} {
		for _, addr := range m.GetAddrHeader(field) {
			if hasNonASCII(addr.Address) {
				return true
			}
		}
	}
	return false
}

func (c *Client) buildMIME(msg mail.Message) (*gomail.Msg, mail.Receipt) {
	if !msg.ValidDeliveryHeaders() || !msg.ValidUTF8Bodies() || hasNonASCII(msg.DeliveryID) {
		return nil, mail.Receipt{}
	}
	from := c.from
	if msg.From != "" {
		from = parseFrom(msg.From)
	}
	if from == nil {
		return nil, mail.Receipt{}
	}
	receipt := mail.Receipt{Provider: providerName, MessageID: msg.DeliveryID + "@" + from.domain}
	if !receipt.Valid() || !strict.ValidBareEmail(receipt.MessageID) {
		return nil, mail.Receipt{}
	}
	replyTo := c.replyTo
	if msg.ReplyTo != "" {
		replyTo = mail.ParseSender(msg.ReplyTo)
		if replyTo == nil {
			return nil, mail.Receipt{}
		}
	}
	m := gomail.NewMsg()
	m.FromMailAddress(&from.address)
	m.ToMailAddress(&netmail.Address{Address: msg.To})
	if replyTo != nil {
		m.ReplyToMailAddress(replyTo)
	}
	m.Subject(msg.Subject)
	m.SetDate()
	m.SetMessageIDWithValue(receipt.MessageID)
	m.SetGenHeader(mail.EntityRefHeader, msg.DeliveryID)
	m.SetBodyString(gomail.TypeTextPlain, msg.Text)
	if msg.HTML != "" {
		m.AddAlternativeString(gomail.TypeTextHTML, msg.HTML)
	}
	return m, receipt
}

func classifyDialError(ctx context.Context, err error) error {
	if reply, _ := errors.AsType[*textproto.Error](err); reply != nil {
		if reply.Code == smtpAuthFailed {
			return ErrAuthentication
		}
		return mail.ErrRetryable
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return mail.ErrRetryable
}

func classifySendError(ctx context.Context, err error) error {
	if sendErr, _ := errors.AsType[*gomail.SendError](err); sendErr != nil {
		code := sendErr.ErrorCode()
		switch {
		case code == smtpAuthRequired:
			return ErrAuthentication
		case !sendErr.IsTemp() && code >= 500 && code < 600:
			return mail.ErrPermanent
		case ctx.Err() == context.Canceled && code == 0:
			if sendErr.Reason == gomail.ErrSMTPDataClose {
				return errors.Join(mail.ErrRetryable, context.Canceled)
			}
			return context.Canceled
		}
	}
	if ctxerr.Canceled(ctx, err) {
		return context.Canceled
	}
	return mail.ErrRetryable
}
