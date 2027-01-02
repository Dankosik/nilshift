// Package s3store provides a fail-closed, path-style HTTPS S3 client with
// content-length and SHA-256 verification and redacted credentials.
package s3store

import (
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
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

const (
	maxControlBodyBytes     = 64 << 10
	maxTLSHandshakeTimeout  = 5 * time.Second
	idleConnTimeout         = time.Minute
	maxRequestTimeoutMillis = math.MaxInt64 / int64(time.Millisecond)
)

// ErrConfig categorizes invalid s3store configuration fields and files.
var ErrConfig = configerr.New("s3store")

var bucketNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// Config holds path-style S3 endpoint, credential file, CA, and timeout
// settings. Its formatted and logged representations are redacted.
type Config struct {
	// Endpoint must be an HTTPS base URL without a non-root path.
	Endpoint string `json:"Endpoint" yaml:"Endpoint"`
	// Region is the S3 signing region; must be a valid DNS host label without leading or trailing hyphens.
	Region string `json:"Region" yaml:"Region"`
	// Bucket is the target S3 bucket name; must be 3-63 lowercase ASCII letters, digits, dots, or hyphens without adjacent dots.
	Bucket string `json:"Bucket" yaml:"Bucket"`
	// CAFile points to a PEM root CA bundle (or "system") for TLS 1.2+ verification.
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
// with SDK retries and redirects disabled. Store is safe for concurrent use
// after New; a nil or zero Store fails closed with ErrConfig. Call
// CloseIdleConnections on shutdown. Its formatted and logged representations
// are redacted.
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
	endpoint, timeout, err := parseConfig(cfg)
	if err != nil {
		return nil, err
	}
	roots, err := tlsroots.Load(cfg.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	accessKey, secretKey, err := loadCredentials(cfg)
	if err != nil {
		return nil, err
	}
	transport := newTransport(timeout, roots)
	pinned, err := httpclient.StreamingTransport(*endpoint, transport)
	if err != nil {
		return nil, ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	sdk := s3.New(s3.Options{
		BaseEndpoint: aws.String("https://" + endpoint.Host),
		Region:       cfg.Region,
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		Retryer:      aws.NopRetryer{},
		Logger:       logging.Nop{},
		HTTPClient: &http.Client{
			Transport:     boundedResponses{base: pinned},
			Timeout:       timeout,
			CheckRedirect: httpclient.NoRedirect,
		},
	})
	return &Store{
		sdk:       sdk,
		transport: transport,
		bucket:    cfg.Bucket,
		timeout:   timeout,
	}, nil
}

func parseConfig(cfg Config) (*url.URL, time.Duration, error) {
	endpoint, err := httpclient.ParseBaseURL(cfg.Endpoint)
	if err != nil || (endpoint.Path != "" && endpoint.Path != "/") {
		return nil, 0, ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	if !validRegion(cfg.Region) {
		return nil, 0, ErrConfig.Field("Region", configerr.Invalid)
	}
	if !validBucketName(cfg.Bucket) {
		return nil, 0, ErrConfig.Field("Bucket", configerr.Invalid)
	}
	if cfg.RequestTimeoutMillis <= 0 || cfg.RequestTimeoutMillis > maxRequestTimeoutMillis {
		return nil, 0, ErrConfig.Field("RequestTimeoutMillis", configerr.OutOfRange)
	}
	return endpoint, time.Duration(cfg.RequestTimeoutMillis) * time.Millisecond, nil
}

func validRegion(region string) bool {
	return smithyhttp.ValidHostLabel(region) && strings.Trim(region, "-") == region
}

func validBucketName(name string) bool {
	return bucketNamePattern.MatchString(name) && !strings.Contains(name, "..")
}

func loadCredentials(cfg Config) (accessKey, secretKey string, err error) {
	accessKey, err = readCredentialToken(cfg.AccessKeyIDFile)
	if err != nil {
		return "", "", ErrConfig.File("AccessKeyIDFile", err, secretfile.ErrInvalid)
	}
	secretKey, err = readCredentialToken(cfg.SecretAccessKeyFile)
	if err != nil {
		return "", "", ErrConfig.File("SecretAccessKeyFile", err, secretfile.ErrInvalid)
	}
	return accessKey, secretKey, nil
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

func newTransport(timeout time.Duration, roots *x509.CertPool) *http.Transport {
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: timeout}).DialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
		IdleConnTimeout:       idleConnTimeout,
		TLSHandshakeTimeout:   min(timeout, maxTLSHandshakeTimeout),
		ResponseHeaderTimeout: timeout,
		DisableCompression:    true,
	}
}

type boundedResponses struct {
	base http.RoundTripper
}

func (t boundedResponses) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	writeAck := req.Method == http.MethodPut || req.Method == http.MethodDelete
	nonSuccess := resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices
	if resp.Body != nil && (writeAck || nonSuccess) {
		resp.Body = http.MaxBytesReader(nil, resp.Body, maxControlBodyBytes)
	}
	return resp, nil
}

func (t boundedResponses) CloseIdleConnections() {
	if closer, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

func (s *Store) ready() bool {
	return s != nil && s.sdk != nil
}

// Client returns the underlying AWS SDK v2 S3 client, or nil if s is nil or unopened.
func (s *Store) Client() *s3.Client {
	if s == nil {
		return nil
	}
	return s.sdk
}

// RequestTimeout returns the configured per-request timeout, or zero if s is nil or unopened.
func (s *Store) RequestTimeout() time.Duration {
	if s == nil {
		return 0
	}
	return s.timeout
}

// CloseIdleConnections closes idle HTTP connections on the store's transport.
func (s *Store) CloseIdleConnections() {
	if s != nil && s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}
