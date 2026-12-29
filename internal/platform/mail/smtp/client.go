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
	"unicode/utf8"

	gomail "github.com/wneessen/go-mail"
	"golang.org/x/net/idna"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/internal/reason"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName        = "smtp"
	defaultSTARTTLSPort = 587
	defaultImplicitPort = 465
	ErrAuthentication   = reason.ErrSMTPAuth
)

var ErrConfig = configerr.New(providerName)

type Config struct {
	Host                 string `json:"Host" yaml:"Host"`
	Port                 int    `json:"Port" yaml:"Port"`
	Username             string `json:"Username" yaml:"Username"`
	PasswordFile         string `json:"PasswordFile" yaml:"PasswordFile"`
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:"ReplyTo" yaml:"ReplyTo"`
	ImplicitTLS          bool   `json:"ImplicitTLS" yaml:"ImplicitTLS"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

func (Config) String() string { return "[redacted]" }

func (Config) GoString() string { return "smtp.Config{[redacted]}" }

func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Client struct {
	client        *gomail.Client
	from, replyTo *netmail.Address
	timeout       time.Duration
}

type bindSocketKey struct{}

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

func (Client) String() string { return "[redacted]" }

func (Client) GoString() string { return "smtp.Client{[redacted]}" }

func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	if !endpoint.ValidTargetHost(cfg.Host) {
		return nil, ErrConfig.Field("Host", configerr.Invalid)
	}
	defaultPort := defaultSTARTTLSPort
	if cfg.ImplicitTLS {
		defaultPort = defaultImplicitPort
	}
	port := cmp.Or(cfg.Port, defaultPort)
	if port < 1 || port > 65535 {
		return nil, ErrConfig.Field("Port", configerr.OutOfRange)
	}
	if cfg.Username == "" && cfg.PasswordFile != "" {
		return nil, ErrConfig.Field("Username", configerr.Required)
	}
	if cfg.Username != "" && cfg.PasswordFile == "" {
		return nil, ErrConfig.Field("PasswordFile", configerr.Required)
	}
	if cfg.Username != "" && !strict.CleanText(cfg.Username) {
		return nil, ErrConfig.Field("Username", configerr.Invalid)
	}
	from := parseFrom(cfg.From)
	if from == nil {
		return nil, ErrConfig.Field("From", configerr.Invalid)
	}
	_, domain, _ := strings.CutLast(from.Address, "@")
	if strict.CanonicalUUIDLen+1+len(domain) > mail.MaxMessageIDBytes {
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
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, tlsroots.System))
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.Host, RootCAs: roots}
	opts := []gomail.Option{
		gomail.WithPort(port),
		gomail.WithTimeout(timeout),
		gomail.WithDialContextFunc(dialSMTP(tlsConfig, cfg.ImplicitTLS)),
		gomail.WithTLSConfig(tlsConfig),
		gomail.WithoutNoop(),
		gomail.WithoutRset(),
	}
	if cfg.ImplicitTLS {
		opts = append(opts, gomail.WithTLSPolicy(gomail.TLSOpportunistic))
	} else {
		opts = append(opts, gomail.WithTLSPolicy(gomail.TLSMandatory))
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
	return &Client{
		client:  mc,
		from:    from,
		replyTo: replyTo,
		timeout: timeout,
	}, nil
}

func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.client == nil {
		return mail.Receipt{}, mail.ErrPermanent
	}
	m, msgID, err := c.buildMIME(msg)
	receipt := mail.Receipt{Provider: providerName, MessageID: msgID}
	if err != nil || !receipt.Valid() {
		return mail.Receipt{}, mail.ErrPermanent
	}
	sendCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var stop func() bool
	dialCtx := context.WithValue(sendCtx, bindSocketKey{}, func(conn net.Conn) {
		stop = context.AfterFunc(sendCtx, func() { _ = conn.Close() })
	})
	session, err := c.client.DialToSMTPClientWithContext(dialCtx)
	if stop != nil {
		defer stop()
	}
	if err != nil {
		if ctx.Err() != nil {
			return mail.Receipt{}, ctx.Err()
		}
		return mail.Receipt{}, classifyError(ctx, err)
	}
	defer func() { _ = c.client.CloseWithSMTPClient(session) }()
	if err := sendCtx.Err(); err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	if supported, _ := session.Extension("SMTPUTF8"); !supported && requiresSMTPUTF8(m) {
		return mail.Receipt{}, mail.ErrPermanent
	}
	if err := c.client.SendWithSMTPClient(session, m); err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	return receipt, nil
}

func parseFrom(raw string) *netmail.Address {
	from := mail.ParseSender(raw)
	if from == nil {
		return nil
	}
	local, domain, _ := strings.CutLast(from.Address, "@")
	if utf8.RuneCountInString(domain) != len(domain) {
		ascii, err := idna.Lookup.ToASCII(domain)
		if err != nil || ascii == "" {
			return nil
		}
		from.Address = local + "@" + ascii
	}
	return from
}

func requiresSMTPUTF8(m *gomail.Msg) bool {
	for _, field := range []gomail.AddrHeader{gomail.HeaderFrom, gomail.HeaderTo, gomail.HeaderReplyTo} {
		for _, addr := range m.GetAddrHeader(field) {
			if utf8.RuneCountInString(addr.Address) != len(addr.Address) {
				return true
			}
		}
	}
	return false
}

func (c *Client) buildMIME(msg mail.Message) (*gomail.Msg, string, error) {
	if !msg.ValidDeliveryHeaders() || utf8.RuneCountInString(msg.DeliveryID) != len(msg.DeliveryID) {
		return nil, "", mail.ErrPermanent
	}
	from := c.from
	if msg.From != "" {
		from = parseFrom(msg.From)
	}
	if from == nil {
		return nil, "", mail.ErrPermanent
	}
	replyTo := c.replyTo
	if msg.ReplyTo != "" {
		replyTo = mail.ParseSender(msg.ReplyTo)
		if replyTo == nil {
			return nil, "", mail.ErrPermanent
		}
	}
	m := gomail.NewMsg()
	m.FromMailAddress(from)
	m.ToMailAddress(&netmail.Address{Address: msg.To})
	if replyTo != nil {
		m.ReplyToMailAddress(replyTo)
	}
	_, domain, _ := strings.CutLast(from.Address, "@")
	msgID := msg.DeliveryID + "@" + domain
	if !strict.ValidBareEmail(msgID) {
		return nil, "", mail.ErrPermanent
	}
	m.Subject(msg.Subject)
	m.SetDate()
	m.SetMessageIDWithValue(msgID)
	m.SetGenHeader(mail.EntityRefHeader, msg.DeliveryID)
	m.SetBodyString(gomail.TypeTextPlain, msg.Text)
	if msg.HTML != "" {
		m.AddAlternativeString(gomail.TypeTextHTML, msg.HTML)
	}
	return m, msgID, nil
}

func classifyError(ctx context.Context, err error) error {
	if reply, ok := errors.AsType[*textproto.Error](err); ok && reply.Code == 535 {
		return ErrAuthentication
	}
	if sendErr, ok := errors.AsType[*gomail.SendError](err); ok {
		if sendErr.ErrorCode() == 530 {
			return ErrAuthentication
		}
		if !sendErr.IsTemp() && sendErr.ErrorCode() >= 500 && sendErr.ErrorCode() < 600 {
			return mail.ErrPermanent
		}
		if sendErr.Reason == gomail.ErrSMTPDataClose && ctx.Err() == context.Canceled {
			return errors.Join(mail.ErrRetryable, context.Canceled)
		}
	}
	if ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return mail.ErrRetryable
}
