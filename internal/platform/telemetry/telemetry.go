package telemetry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/httpclient"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltrace"
	"example.com/backend/internal/platform/telemetry/otelviews"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	defaultExportInterval = 15 * time.Second
	exportTimeout         = time.Second
	defaultShutdownWait   = 500 * time.Millisecond
	maxCollectorResponse  = 64 << 10
	maxQueueSize          = 2048
	maxExportBatchSize    = 512
)

var ErrConfig = configerr.New("telemetry")

type Config struct {
	Enabled              bool    `yaml:"Enabled"`
	Endpoint             string  `yaml:"Endpoint"`
	CAFile               string  `yaml:"CAFile"`
	SampleRatio          float64 `yaml:"SampleRatio"`
	ExportIntervalMillis int64   `yaml:"ExportIntervalMillis"`
}

func (c Config) Validate() error {
	_, err := c.validateAndLoadRoots()
	return err
}

func (c Config) ValidateSettings() error {
	if !c.Enabled {
		return nil
	}
	if _, _, err := endpoint.Target(c.Endpoint); err != nil {
		return ErrConfig.Field("Endpoint", configerr.Invalid)
	}
	if c.CAFile == tlsroots.System {
		return fmt.Errorf("explicit trust roots required: %w", ErrConfig.Field("CAFile", configerr.Unsupported))
	}
	if math.IsNaN(c.SampleRatio) || c.SampleRatio <= 0 || c.SampleRatio > 1 {
		return fmt.Errorf("must be in (0, 1]: %w", ErrConfig.Field("SampleRatio", configerr.OutOfRange))
	}
	if c.ExportIntervalMillis != 0 && (c.ExportIntervalMillis < 100 || c.ExportIntervalMillis > 60000) {
		return fmt.Errorf("must be 0 or 100..60000: %w", ErrConfig.Field("ExportIntervalMillis", configerr.OutOfRange))
	}
	if c.CAFile == "" {
		return ErrConfig.Field("CAFile", configerr.Invalid)
	}
	return nil
}

func (c Config) validateAndLoadRoots() (*x509.CertPool, error) {
	if err := c.ValidateSettings(); err != nil || !c.Enabled {
		return nil, err
	}
	roots, err := tlsroots.LoadFile(c.CAFile)
	if err != nil {
		return nil, ErrConfig.File("CAFile", err, tlsroots.ErrInvalid)
	}
	return roots, nil
}

type Handle struct {
	shutdownOnce               sync.Once
	shutdownErr                error
	tracerProvider             *sdktrace.TracerProvider
	traceExporter              sdktrace.SpanExporter
	meterProvider              *sdkmetric.MeterProvider
	unregisterRuntimeObservers func()
	client                     *http.Client
}

func Start(ctx context.Context, serviceName string, cfg Config) (*Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start, err := Prepare(serviceName, cfg)
	if err != nil {
		return nil, err
	}
	return start(ctx)
}

func Prepare(serviceName string, cfg Config) (func(context.Context) (*Handle, error), error) {
	if !ValidServiceName(serviceName) {
		return nil, ErrConfig.Field("ServiceName", configerr.Invalid)
	}
	roots, err := cfg.validateAndLoadRoots()
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (*Handle, error) {
		return startPrepared(ctx, serviceName, cfg, roots)
	}, nil
}

func startPrepared(ctx context.Context, serviceName string, cfg Config, roots *x509.CertPool) (*Handle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
		otel.SetTracerProvider(tp)
		oteltrace.Configure()
		return &Handle{tracerProvider: tp}, nil
	}
	for _, entry := range os.Environ() {
		key, value, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "OTEL_EXPORTER_OTLP_") && strings.TrimSpace(value) != "" {
			return nil, ErrConfig.Field("ExporterEnvironment", configerr.Conflict)
		}
	}
	client, err := newCollectorClient(cfg.Endpoint, roots)
	if err != nil {
		return nil, fmt.Errorf("collector HTTP client initialization failed: %w", configerr.ErrAssembly)
	}
	tel := &Handle{client: client}
	initCtx := context.WithoutCancel(ctx)
	err = tel.startExport(initCtx, serviceName, cfg)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		_ = tel.shutdown(initCtx, exportTimeout)
		return nil, err
	}
	otel.SetTracerProvider(tel.tracerProvider)
	oteltrace.Configure()
	otel.SetMeterProvider(tel.meterProvider)
	return tel, nil
}

func newCollectorClient(host string, roots *x509.CertPool) (*http.Client, error) {
	transport := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   500 * time.Millisecond,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			RootCAs:    roots,
		},
		TLSHandshakeTimeout:   500 * time.Millisecond,
		ResponseHeaderTimeout: exportTimeout,
		MaxIdleConns:          4,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       30 * time.Second,
	}
	return httpclient.Restrict(url.URL{Scheme: "https", Host: host}, transport, httpclient.Limits{
		Timeout:          exportTimeout,
		MaxResponseBytes: maxCollectorResponse,
	})
}

func (h *Handle) startExport(ctx context.Context, serviceName string, cfg Config) error {
	interval := defaultExportInterval
	if cfg.ExportIntervalMillis > 0 {
		interval = time.Duration(cfg.ExportIntervalMillis) * time.Millisecond
	}
	res := resource.NewSchemaless(
		semconv.ServiceName(serviceName),
		semconv.ServiceInstanceID(uuid.New().String()),
	)
	traceExp, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(cfg.Endpoint),
		otlptracehttp.WithHTTPClient(h.client),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
		otlptracehttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		return fmt.Errorf("trace exporter initialization failed: %w", ErrConfig.Field("TraceExporter", configerr.Invalid))
	}
	h.traceExporter = traceExp
	batchTimeout := min(interval, 2*time.Second)
	h.tracerProvider = sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
		sdktrace.WithBatcher(traceExp,
			sdktrace.WithMaxQueueSize(maxQueueSize),
			sdktrace.WithMaxExportBatchSize(maxExportBatchSize),
			sdktrace.WithBatchTimeout(batchTimeout),
			sdktrace.WithExportTimeout(exportTimeout),
		),
	)

	metricExp, err := otlpmetrichttp.New(ctx,
		otlpmetrichttp.WithEndpoint(cfg.Endpoint),
		otlpmetrichttp.WithHTTPClient(h.client),
		otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{Enabled: false}),
		otlpmetrichttp.WithMaxResponseSize(maxCollectorResponse),
	)
	if err != nil {
		return fmt.Errorf("metric exporter initialization failed: %w", ErrConfig.Field("MetricExporter", configerr.Invalid))
	}
	h.meterProvider = sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithView(otelviews.Default()...),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp,
			sdkmetric.WithInterval(interval),
			sdkmetric.WithTimeout(exportTimeout),
			sdkmetric.WithProducer(NewSchedulerLatencyProducer()),
		)),
	)
	h.unregisterRuntimeObservers, err = ObserveRuntime(h.meterProvider)
	if err != nil {
		return fmt.Errorf("%w: runtime metric registration failed", configerr.ErrAssembly)
	}
	return nil
}

type shutdownError struct{ cause error }

func (shutdownError) Error() string      { return "telemetry shutdown failed" }
func (e shutdownError) GoString() string { return e.Error() }
func (e shutdownError) Unwrap() error    { return e.cause }

func (h *Handle) Shutdown(ctx context.Context, timeout time.Duration) error {
	if h == nil {
		return nil
	}
	h.shutdownOnce.Do(func() {
		if err := h.shutdown(ctx, timeout); err != nil {
			h.shutdownErr = shutdownError{cause: err}
		}
	})
	return h.shutdownErr
}

func (h *Handle) shutdown(parent context.Context, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = defaultShutdownWait
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	var wg sync.WaitGroup
	var metricErr error
	if h.meterProvider != nil {
		wg.Go(func() {
			metricErr = h.meterProvider.Shutdown(ctx)
		})
	}
	var traceErr error
	if h.tracerProvider != nil {
		traceErr = h.tracerProvider.Shutdown(ctx)
		if traceErr != nil && h.traceExporter != nil {
			traceErr = errors.Join(traceErr, h.traceExporter.Shutdown(ctx))
		}
	}
	wg.Wait()
	if h.unregisterRuntimeObservers != nil {
		h.unregisterRuntimeObservers()
	}
	if h.client != nil {
		h.client.CloseIdleConnections()
	}
	return errors.Join(metricErr, traceErr)
}

func ValidServiceName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return false
		}
	}
	return true
}
