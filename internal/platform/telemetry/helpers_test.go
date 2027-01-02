package telemetry_test

import (
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"

	"example.com/backend/internal/platform/telemetry/oteltest"
)

func saveGlobals(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	oteltest.SetLogOutput(t, io.Discard)
}

func captureGlobals(t *testing.T) *oteltest.LogBuffer {
	t.Helper()
	oteltest.IsolateGlobals(t)
	return oteltest.CaptureLogs(t)
}

func writeCertPEM(t *testing.T, cert *x509.Certificate) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "ca.pem")
	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func otlpCaptureHandler(capture *collectorCapture, status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer gz.Close()
			reader = gz
		}
		body, _ := io.ReadAll(reader)
		capture.add(r.URL.Path, body)
		w.WriteHeader(status)
	}
}

func newTLSCollector(t *testing.T, status int) (*httptest.Server, string, *collectorCapture) {
	t.Helper()
	capture := &collectorCapture{}
	srv := httptest.NewTestServer(t, otlpCaptureHandler(capture, status))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	caFile := writeCertPEM(t, srv.Certificate())
	return srv, caFile, capture
}

type collectorCapture struct {
	mu      sync.Mutex
	traces  [][]byte
	metrics [][]byte
}

func (c *collectorCapture) add(path string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := bytes.Clone(body)
	switch path {
	case "/v1/traces":
		c.traces = append(c.traces, copied)
	case "/v1/metrics":
		c.metrics = append(c.metrics, copied)
	}
}

func (c *collectorCapture) snapshot() (traces, metrics [][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.traces), slices.Clone(c.metrics)
}

func unmarshalOTLP(t *testing.T, capture *collectorCapture) ([]*coltracepb.ExportTraceServiceRequest, []*colmetricspb.ExportMetricsServiceRequest) {
	t.Helper()
	traces, metrics := capture.snapshot()
	traceReqs := make([]*coltracepb.ExportTraceServiceRequest, len(traces))
	for i, raw := range traces {
		req := new(coltracepb.ExportTraceServiceRequest)
		if err := proto.Unmarshal(raw, req); err != nil {
			t.Fatal(err)
		}
		traceReqs[i] = req
	}
	metricReqs := make([]*colmetricspb.ExportMetricsServiceRequest, len(metrics))
	for i, raw := range metrics {
		req := new(colmetricspb.ExportMetricsServiceRequest)
		if err := proto.Unmarshal(raw, req); err != nil {
			t.Fatal(err)
		}
		metricReqs[i] = req
	}
	return traceReqs, metricReqs
}

func resourceInstanceIDs(t *testing.T, capture *collectorCapture, wantService string) (traceIDs, metricIDs map[string]bool) {
	t.Helper()
	traceIDs, metricIDs = map[string]bool{}, map[string]bool{}
	traceReqs, metricReqs := unmarshalOTLP(t, capture)
	checkResource := func(kind string, attrs []*commonpb.KeyValue, dst map[string]bool) {
		var serviceName, instance string
		for _, kv := range attrs {
			switch kv.GetKey() {
			case "service.name":
				serviceName = kv.GetValue().GetStringValue()
			case "service.instance.id":
				instance = kv.GetValue().GetStringValue()
			}
		}
		if serviceName != wantService {
			t.Fatalf("%s resource service.name = %q, want %q", kind, serviceName, wantService)
		}
		dst[instance] = true
	}
	for _, req := range traceReqs {
		for _, rs := range req.GetResourceSpans() {
			checkResource("trace", rs.GetResource().GetAttributes(), traceIDs)
		}
	}
	for _, req := range metricReqs {
		for _, rm := range req.GetResourceMetrics() {
			checkResource("metric", rm.GetResource().GetAttributes(), metricIDs)
		}
	}
	return traceIDs, metricIDs
}

func newLoopbackCert(t *testing.T) (tls.Certificate, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caFile := writeCertPEM(t, parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: parsed}, caFile
}

func newLoopbackTLSServer(t *testing.T, tlsCfg *tls.Config, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = tlsCfg
	srv.StartTLS()
	return srv
}

func emitSampleTelemetry(t *testing.T, spanName, counterName string) {
	t.Helper()
	ctx, span := otel.Tracer("telemetry-test").Start(t.Context(), spanName)
	counter, err := otel.Meter("telemetry-test").Int64Counter(counterName)
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(ctx, 1)
	span.End()
}
