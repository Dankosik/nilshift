// Package s3store provides a fail-closed, path-style HTTPS S3 client with
// content-length and SHA-256 verification and redacted credentials.
package s3store

import (
	"crypto/tls"
	"log/slog"
	"math"
	"net"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/logging"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/secretfile"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/service/tlsroots"
	"example.com/backend/internal/platform/web/httpclient"
)

// ErrConfig categorizes invalid s3store configuration fields and files.
var ErrConfig = configerr.New("s3store")

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// Config holds path-style S3 endpoint, credential file, CA, and timeout
// settings. Its formatted and logged representations are redacted.
type Config struct {
	// Endpoint must be an HTTPS base URL without a non-root path.
	Endpoint string `json:"Endpoint" yaml:"Endpoint"`
	Region   string `json:"Region" yaml:"Region"`
	Bucket   string `json:"Bucket" yaml:"Bucket"`
	// CAFile points to a PEM root CA bundle for TLS 1.2+ verification.
	CAFile string `json:"CAFile" yaml:"CAFile"`
	// AccessKeyIDFile and SecretAccessKeyFile point to secret files holding static credentials.
	AccessKeyIDFile     string `json:"AccessKeyIDFile" yaml:"AccessKeyIDFile"`
	SecretAccessKeyFile string `json:"SecretAccessKeyFile" yaml:"SecretAccessKeyFile"`
	// RequestTimeoutMillis bounds per-request timeouts; must be > 0.
	RequestTimeoutMillis int64 `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

// String redacts Config when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts Config in %#v formatting.
func (Config) GoString() string { return "s3store.Config{[redacted]}" }

// LogValue redacts Config in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Store wraps an S3 client pinned to one HTTPS path-style endpoint and bucket
// with SDK retries and redirects disabled. Call CloseIdleConnections on
// shutdown. Its formatted and logged representations are redacted.
type Store struct {
	sdk       *s3.Client
	transport *http.Transport
	bucket    string
	timeout   time.Duration
}

// String redacts Store when formatted.
func (Store) String() string { return "[redacted]" }

// GoString redacts Store in %#v formatting.
func (Store) GoString() string { return "s3store.Store{[redacted]}" }

// LogValue redacts Store in structured logs.
func (*Store) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg, loads TLS roots and static credential files, and builds a
// path-style HTTPS Store with no automatic retries, no redirects, and 64 KiB
// caps on error and write-acknowledgment bodies.
func New(cfg Config) (*Store, error) {
	u, err := httpclient.ParseBaseURL(cfg.Endpoint)
	if err != nil || (u.Path != "" && u.Path != "/") {
		return nil, ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	if !smithyhttp.ValidHostLabel(cfg.Region) || strings.Trim(cfg.Region, "-") != cfg.Region {
		return nil, ErrConfig.Field("Region", configerr.Invalid)
	}
	if !bucketName.MatchString(cfg.Bucket) {
		return nil, ErrConfig.Field("Bucket", configerr.Invalid)
	}
	if cfg.RequestTimeoutMillis <= 0 || cfg.RequestTimeoutMillis > time.Duration(math.MaxInt64).Milliseconds() {
		return nil, ErrConfig.Field("RequestTimeoutMillis", configerr.OutOfRange)
	}
	timeout := time.Duration(cfg.RequestTimeoutMillis) * time.Millisecond
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	access, err := readCredentialToken(cfg.AccessKeyIDFile)
	if err != nil {
		return nil, ErrConfig.File("AccessKeyIDFile", err, secretfile.ErrInvalid)
	}
	secret, err := readCredentialToken(cfg.SecretAccessKeyFile)
	if err != nil {
		return nil, ErrConfig.File("SecretAccessKeyFile", err, secretfile.ErrInvalid)
	}
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: timeout}).DialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		IdleConnTimeout:       time.Minute,
		TLSHandshakeTimeout:   min(timeout, 5*time.Second),
		ResponseHeaderTimeout: timeout,
		DisableCompression:    true,
	}
	pinned, err := httpclient.StreamingTransport(*u, transport)
	if err != nil {
		return nil, ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	sdk := s3.New(s3.Options{
		BaseEndpoint: aws.String("https://" + u.Host),
		Region:       cfg.Region,
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(access, secret, ""),
		Retryer:      aws.NopRetryer{},
		Logger:       logging.Nop{},
		HTTPClient: &http.Client{
			Transport:     boundedResponses{pinned},
			Timeout:       timeout,
			CheckRedirect: httpclient.NoRedirect,
		},
	})
	return &Store{sdk: sdk, transport: transport, bucket: cfg.Bucket, timeout: timeout}, nil
}

type boundedResponses struct{ base http.RoundTripper }

func (t boundedResponses) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	writeAck := req.Method == http.MethodPut || req.Method == http.MethodDelete
	if writeAck || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		resp.Body = http.MaxBytesReader(nil, resp.Body, 64<<10)
	}
	return resp, nil
}

func readCredentialToken(path string) (string, error) {
	token, err := secretfile.Read(path)
	if err != nil {
		return "", err
	}
	if !strict.CleanToken(token) {
		return "", secretfile.ErrInvalid
	}
	return token, nil
}

// Client returns the underlying AWS SDK v2 S3 client.
func (s *Store) Client() *s3.Client { return s.sdk }

// RequestTimeout returns the configured per-request timeout.
func (s *Store) RequestTimeout() time.Duration { return s.timeout }

// CloseIdleConnections closes idle HTTP connections on the store's transport.
func (s *Store) CloseIdleConnections() {
	if s != nil && s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}
