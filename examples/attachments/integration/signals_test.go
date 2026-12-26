//go:build integration

package integration_test

import (
	"crypto/tls"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"strings"
	"testing"

	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

type journeySignals struct {
	traces, metrics, replies, api, worker probe.SyncBuffer
	private                               []string
}

func (s *journeySignals) collector(t *testing.T) *telemetry.Config {
	t.Helper()
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var dst *probe.SyncBuffer
		switch r.URL.Path {
		case "/v1/traces":
			dst = &s.traces
		case "/v1/metrics":
			dst = &s.metrics
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if _, err := io.Copy(dst, r.Body); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	ca := t.TempDir() + "/collector.crt"
	check(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	return &telemetry.Config{Enabled: true, Endpoint: strings.TrimPrefix(server.URL, "https://"), CAFile: ca, SampleRatio: 1}
}

type journeyTransport struct {
	*http.Transport
	replies *probe.SyncBuffer
}

func (tr journeyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	res, err := tr.Transport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	raw, err := httputil.DumpResponse(res, res.Header.Get("Content-Type") != "application/octet-stream")
	if err != nil {
		_ = res.Body.Close()
		return nil, err
	}
	_, _ = tr.replies.Write(raw)
	return res, nil
}

func (s *journeySignals) stop(t *testing.T, r *replica) {
	t.Helper()
	check(t, r.Stop())
	_, _ = s.api.Write([]byte(r.Output()))
}

func (s *journeySignals) verify(t *testing.T, site *site, bucket *seaweed.Server, proxy *seaweed.Proxy) {
	t.Helper()
	var records string
	check(t, site.admin.QueryRow(t.Context(), "SELECT string_agg(args::text||errors::text,'') FROM app.river_job").Scan(&records))
	s.private = append(s.private, bucket.Endpoint, proxy.Endpoint, bucket.API.AccessKeyID, bucket.API.SecretAccessKey,
		bucket.Worker.AccessKeyID, bucket.Worker.SecretAccessKey, site.tenant)
	for _, ch := range []struct {
		name, raw string
		want      []string
	}{
		{"client", s.replies.String(), []string{"201 Created", "dependency_unavailable", "outcome_unknown"}},
		{"API", s.api.String(), []string{"http request", "dependency_unavailable", "outcome_unknown"}},
		{"worker", s.worker.String(), []string{"attachment reconciliation", "attachment_list_failure"}},
		{"River", records, []string{"attachment_list_failure"}},
		{"proxy", proxy.Logs.String(), []string{"PUT ", "DELETE ", "GET offline"}},
		{"SeaweedFS", bucket.Logs(t), []string{"TLS handshake error"}},
		{"traces", s.traces.String(), []string{"http.route", "outcome_unknown", "river.attempt", "attachment_list_failure"}},
		{"metrics", s.metrics.String(), []string{"http.server.request.duration", "jobs_attempts_total"}},
	} {
		for _, control := range ch.want {
			if !strings.Contains(ch.raw, control) {
				t.Errorf("%s missing %s", ch.name, control)
			}
		}
		for _, value := range s.private {
			if strings.Contains(ch.raw, value) || strings.Contains(ch.raw, strings.ReplaceAll(value, "/", "%2F")) {
				t.Errorf("private attachment data in %s", ch.name)
				break
			}
		}
	}
}
