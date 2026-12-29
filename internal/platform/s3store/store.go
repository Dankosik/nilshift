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

	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/tlsroots"
)

var ErrConfig = configerr.New("s3store")

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

type Config struct {
	Endpoint             string `json:"Endpoint" yaml:"Endpoint"`
	Region               string `json:"Region" yaml:"Region"`
	Bucket               string `json:"Bucket" yaml:"Bucket"`
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	AccessKeyIDFile      string `json:"AccessKeyIDFile" yaml:"AccessKeyIDFile"`
	SecretAccessKeyFile  string `json:"SecretAccessKeyFile" yaml:"SecretAccessKeyFile"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

func (Config) String() string       { return "[redacted]" }
func (Config) GoString() string     { return "s3store.Config{[redacted]}" }
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Store struct {
	sdk       *s3.Client
	transport *http.Transport
	bucket    string
	timeout   time.Duration
}

func (Store) String() string        { return "[redacted]" }
func (Store) GoString() string      { return "s3store.Store{[redacted]}" }
func (*Store) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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

func (s *Store) Client() *s3.Client { return s.sdk }

func (s *Store) RequestTimeout() time.Duration { return s.timeout }

func (s *Store) CloseIdleConnections() {
	if s != nil && s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}
