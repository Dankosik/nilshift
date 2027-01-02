//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/probe"
)

func TestEstimateHostAdoption(t *testing.T) {
	dir := copyEstimates(t, "v1")
	api := buildEstimateHost(t, dir, "api")
	host := buildEstimateHost(t, dir, "host")
	cluster, _ := startEstimates(t, dir)
	seedEstimate(t, cluster, estimateID)
	sql := func(query string) string { return postgrestest.PSQL(t, cluster.Container, "estimates", query) }

	const revoke = "REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM estimates_app"
	const grant = "GRANT USAGE ON SEQUENCE app.river_job_id_seq TO estimates_app"
	sql(revoke)
	for _, binary := range []string{api, host} {
		if !strings.Contains(checkColdEstimateHost(t, binary, cluster), `"phase":"enqueue","outcome":"unavailable"`) {
			t.Fatal("missing enqueue denial at startup")
		}
	}
	sql(grant)
	server := startEstimateHost(t, api, cluster)
	if sql(`SELECT count(*)>0 AND bool_and(s.ssl) FROM pg_stat_activity a JOIN pg_stat_ssl s USING(pid)
        WHERE a.usename='estimates_app' AND a.datname='estimates'`) != "t" {
		t.Fatal("missing TLS sessions for the application role")
	}
	sql(revoke)
	checkEstimateReady(t, server.base, 503)
	sql(grant)
	checkEstimateReady(t, server.base, 200)
	checkEstimateSurface(t, server.base)
	original := loseEstimateApproval(t, server.base)
	server.stop(t)
	const sessions = "SELECT count(*) FROM pg_stat_activity WHERE usename='estimates_app'"
	if sql(sessions) != "0" {
		t.Fatal("sessions survived process shutdown")
	}
	const approval = `SELECT j.id FROM app.estimate_approvals a JOIN app.river_job j ON j.args=jsonb_build_object('number', a.number)
		WHERE a.number=1 AND a.revision=3 AND a.amount_minor=72500 AND j.kind='estimate_approved_v1'
		AND j.queue='notices' AND j.state='available' AND j.attempt=0
		AND (SELECT count(*) FROM app.estimate_approvals)=1 AND (SELECT count(*) FROM app.river_job)=1`
	job := sql(approval)
	if job == "" {
		t.Fatal("missing approval or notice")
	}
	checkEstimateTrace(t, server.process.Stdout(), original.Header.Get("Traceparent"), sql(`SELECT metadata FROM app.river_job`))
	existing := startEstimateHost(t, host, cluster)
	checkEstimateSurface(t, existing.base)
	replay := estimateRequest(t, existing.base, "employee", "/approvals", estimateKey, estimateReview, original.StatusCode, "true")
	if !bytes.Equal(replay.Body, original.Body) {
		t.Fatal("approval changed across hosts")
	}
	const different = `{"estimate_id":"` + estimateID + `","revision":2}`
	estimateRequest(t, existing.base, "employee", "/approvals", estimateKey, different, 422, "")
	estimateRequest(t, existing.base, "employee", "/approvals", uuid.New().String(), different, 409, "")
	sql("UPDATE app.estimate_access SET can_approve=false")
	estimateRequest(t, existing.base, "employee", "/approvals", estimateKey, estimateReview, 403, "")
	estimateRequest(t, existing.base, "employee", "/approvals", estimateKey, different, 403, "")
	estimateRequest(t, existing.base, "viewer", "/estimates/"+estimateID, "", "", 200, "")
	sql("UPDATE app.estimate_access SET can_approve=true WHERE employee_id='" + estimateEmployee + "'")
	sql("REVOKE UPDATE (lock_only) ON app.estimate_access FROM estimates_app")
	checkEstimateReady(t, existing.base, 503)
	sql("GRANT UPDATE (lock_only) ON app.estimate_access TO estimates_app")
	checkEstimateReady(t, existing.base, 200)
	drainEstimateHost(t, existing, original.Body)
	if sql(sessions) != "0" {
		t.Fatal("host left sessions after drain")
	}
	estimateConfig(t, cluster, filepath.Join(dir, "cmd", "host"))
	adoptiontest.RunGoTest(t, dir, []string{"-tags=integration", "-mod=readonly", "-count=1", "-race", "./cmd/host"},
		adoptiontest.RequiredTest{Package: "example.com/backend/cmd/host", Test: "TestDirectRecovery"})
	if sql(sessions) != "0" || sql(approval) != job {
		t.Fatal("direct recovery leaked sessions or replaced the original job")
	}
	t.Logf("HTTP response lost after 201, recovered through the existing host and Go with one notice, job %s", job)
}

func loseEstimateApproval(t *testing.T, base string) webtest.LostReply {
	t.Helper()
	target, err := url.Parse(base)
	check(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{DisableKeepAlives: true}
	original, err := webtest.LoseReply(proxy,
		newEstimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview))
	check(t, err)
	if original.StatusCode != http.StatusCreated || original.Header.Get("Idempotency-Replayed") != "false" ||
		original.Header.Get("Cache-Control") != "no-store" || string(original.Body) != `{"number":1,"amount_minor":72500}` {
		t.Fatal("lost response did not contain the committed approval")
	}
	return original
}

func checkColdEstimateHost(t *testing.T, binary string, cluster *postgrestest.Cluster) string {
	t.Helper()
	dir := t.TempDir()
	base := estimateConfig(t, cluster, dir)
	denied := startHostProc(t, hostProcConfig{dir: dir, env: []string{"GORACE=atexit_sleep_ms=0"}}, binary, "-f", "api.yaml")
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	err := denied.WaitContext(ctx)
	assertLogsRedacted(t, denied.Output(), estimatePrivate...)
	if err == nil || ctx.Err() != nil || !strings.Contains(denied.Stderr(), "phase=startup outcome=failed cause=postgres_target") ||
		strings.Contains(denied.Stdout(), `"role":"http"`) {
		t.Fatalf("expected rejection before HTTP startup, got %v, %s", err, denied.Output())
	}
	probe.WaitClosed(t, strings.TrimPrefix(base, "http://"), 3*time.Second)
	return denied.Stdout()
}

func checkEstimateReady(t *testing.T, base string, status int) {
	t.Helper()
	res := probe.Get(t.Context(), base+"/readyz", 4096)
	check(t, res.Err)
	if res.Status != status {
		t.Fatalf("expected readiness %d, got %d", status, res.Status)
	}
}

func checkEstimateSurface(t *testing.T, base string) {
	t.Helper()
	estimateRequest(t, base, "", "/approvals", "", "{}", 401, "")
	estimateRequest(t, base, probe.Marker, "/estimates//bad", "", "", 401, "")
	estimateRequest(t, base, "", "/unknown", "", "", 401, "")
	estimateRequest(t, base, "viewer", "/approvals", "", "{", 403, "")
	estimateRequest(t, base, "viewer", "/estimates/"+estimateID, "", "", 200, "")
	for _, suffix := range []string{"?", "?amount=10"} {
		estimateRequest(t, base, "employee", "/approvals"+suffix, estimateKey, estimateReview, 400, "")
		estimateRequest(t, base, "employee", "/estimates/"+estimateID+suffix, "", "", 400, "")
	}
	badMethod := estimateRequest(t, base, "employee", "/approvals", "", "", 405, "")
	if badMethod.Header.Get("Allow") != "POST" {
		t.Fatal("missing allowed method")
	}
	estimateRequest(t, base, "employee", "/estimates/"+estimateID, estimateKey, "", 400, "")
	estimateRequest(t, base, "employee", "/approvals", "", estimateReview, 400, "")
	req := newEstimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview)
	req.Header.Add("Idempotency-Key", req.Header.Get("Idempotency-Key"))
	checkEstimateReply(t, probe.Send(req, 4096), 400, "")
	for _, body := range []string{
		estimateReview + "{}", `{"estimate_id":"` + estimateID + `","revision":3,"revision":3}`,
		`{"estimate_id":"` + estimateID + `","revision":3,"amount_minor":1}`,
	} {
		estimateRequest(t, base, "employee", "/approvals", estimateKey, body, 400, "")
	}
	estimateRequest(t, base, "employee", "/approvals", estimateKey, estimateReview+strings.Repeat(" ", 1024), 413, "")
}

func checkEstimateTrace(t *testing.T, logs, parent, metadata string) {
	t.Helper()
	var job struct {
		Reference string `json:"op_ref"`
		Parent    string `json:"traceparent"`
	}
	check(t, json.Unmarshal([]byte(metadata), &job))
	span := correlation.ParseTraceparent(parent)
	if !span.IsValid() || job.Parent != parent || len(job.Reference) != 16 {
		t.Fatal("missing shared trace or operation reference in the job")
	}
	commands := 0
	for line := range strings.Lines(logs) {
		var event struct {
			Message   string `json:"msg"`
			Operation string `json:"operation"`
			Outcome   string `json:"op_outcome"`
			Trace     string `json:"trace_id"`
			Span      string `json:"span_id"`
			Reference string `json:"op_ref"`
		}
		check(t, json.Unmarshal([]byte(line), &event))
		if event.Message != "command" {
			continue
		}
		commands++
		if event.Operation != "estimates.approve" || event.Outcome != "created" || event.Trace != span.TraceID().String() ||
			event.Span != span.SpanID().String() || event.Reference != job.Reference {
			t.Fatal("command correlation lost or a refusal reached the command")
		}
	}
	if commands != 1 {
		t.Fatalf("got %d commands, want one", commands)
	}
	t.Logf("estimates.approve created trace_id=%s op_ref=%s matches the notice", span.TraceID(), job.Reference)
}

func drainEstimateHost(t *testing.T, h *estimateHost, want []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	admitted := make(chan struct{})
	trace := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got100Continue: func() { close(admitted) }})
	body, release := io.Pipe()
	defer release.Close()
	req := newEstimateRequest(t, h.base, "employee", "/approvals", estimateKey, estimateReview).WithContext(trace)
	req.Body, req.GetBody = body, nil
	req.Header.Set("Expect", "100-continue")
	result := make(chan probe.HTTPResult, 1)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, ExpectContinueTimeout: 3 * time.Second}}
	go func() { result <- probe.SendWith(client, req, 4096) }()
	select {
	case <-admitted:
	case <-ctx.Done():
		t.Fatal("host did not admit request")
	}
	check(t, h.process.Signal(syscall.SIGTERM))
	ready := probe.WaitReady(ctx, h.base, 503, 4096)
	check(t, ready.Err)
	if ready.Status != 503 {
		t.Fatal("draining host stayed ready")
	}
	estimateRequest(t, h.base, "employee", "/approvals", estimateKey, estimateReview, 503, "")
	probe.WaitClosed(t, strings.TrimPrefix(h.base, "http://"), 3*time.Second)
	_, err := io.WriteString(release, estimateReview)
	check(t, err)
	check(t, release.Close())
	reply := <-result
	checkEstimateReply(t, reply, 201, "true")
	if !bytes.Equal(reply.Body, want) {
		t.Fatal("admitted replay lost during drain")
	}
	check(t, h.process.WaitContext(ctx))
	h.stop(t)
}
