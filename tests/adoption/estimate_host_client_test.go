//go:build integration

package adoption_test

import (
	"encoding/json/v2"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"

	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/tests/fixtures/probe"
)

const (
	estimateTenant   = "11111111-1111-4111-8111-111111111111"
	estimateEmployee = "22222222-2222-4222-8222-222222222222"
	estimateID       = "33333333-3333-4333-8333-333333333333"
	estimateKey      = "44444444-4444-4444-8444-444444444444"
	estimateManager  = "55555555-5555-4555-8555-555555555555"
	estimateReview   = `{"estimate_id":"` + estimateID + `","revision":3}`
)

func seedEstimate(t *testing.T, cluster *postgrestest.Cluster, id string) {
	t.Helper()
	postgrestest.PSQL(t, cluster.Container, "estimates", `
        SET ROLE estimates_migrator;
        INSERT INTO app.estimates(tenant_id,id,revision,amount_minor) VALUES (:'tenant',:'estimate',3,72500);
        INSERT INTO app.estimate_access(tenant_id,estimate_id,employee_id,can_approve)
        VALUES (:'tenant',:'estimate',:'employee',true), (:'tenant',:'estimate',:'manager',false);`,
		"-v", "tenant="+estimateTenant, "-v", "estimate="+id, "-v", "employee="+estimateEmployee, "-v", "manager="+estimateManager)
}

func buildEstimateHost(t *testing.T, dir, host string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), host)
	run(t, dir, "go", "build", "-mod=readonly", "-race", "-o", path, "./cmd/"+host)
	return path
}

type estimateHost struct {
	base    string
	process *probe.Process
}

var estimatePrivate = []string{probe.Marker, estimateKey, estimateEmployee, estimateManager, "amount_minor", "Bearer ", "INSERT INTO", "SELECT "}

func estimateConfig(t *testing.T, cluster *postgrestest.Cluster, dir string) string {
	t.Helper()
	cfg := pgapi.LocalConfig{
		LocalConfig: service.LocalConfig{Profile: "local", ListenOn: freeLoopbackAddr(t), TimeoutMillis: 2000, MaxBytes: 1024, MaxConcurrent: 4},
		Postgres:    cluster.Config("estimates_app"),
	}
	cfg.Postgres.LockTimeoutMillis = 350
	data, err := yaml.Dump(cfg)
	check(t, err)
	write(t, filepath.Join(dir, "api.yaml"), data)
	return "http://" + cfg.ListenOn
}

func startEstimateHost(t *testing.T, binary string, cluster *postgrestest.Cluster) *estimateHost {
	t.Helper()
	dir := t.TempDir()
	base := estimateConfig(t, cluster, dir)
	process := startHostProc(t, hostProcConfig{dir: dir, env: []string{"GORACE=atexit_sleep_ms=0"}, readyURL: base, forbidden: estimatePrivate}, binary, "-f", "api.yaml")
	return &estimateHost{base: base, process: process}
}

func (h *estimateHost) stop(t *testing.T) {
	t.Helper()
	stopHostProc(t, h.process, "estimates", estimatePrivate...)
	probe.WaitClosed(t, strings.TrimPrefix(h.base, "http://"), time.Second)
}

func newEstimateRequest(t *testing.T, base, actor, path, key, body string) *http.Request {
	t.Helper()
	method := http.MethodGet
	if body != "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
	check(t, err)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if actor != "" {
		req.Header.Set("Authorization", "Bearer "+actor)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", strconv.Quote(key))
	}
	return req
}

func estimateRequest(t *testing.T, base, actor, path, key, body string, status int, replay string) probe.HTTPResult {
	t.Helper()
	res := probe.Send(newEstimateRequest(t, base, actor, path, key, body), 4096)
	checkEstimateReply(t, res, status, replay)
	return res
}

func checkEstimateReply(t *testing.T, res probe.HTTPResult, status int, replay string) {
	t.Helper()
	check(t, res.Err)
	if res.Status != status || res.Header.Get("Cache-Control") != "no-store" || res.Header.Get("Idempotency-Replayed") != replay ||
		len(res.Header.Values("Idempotency-Replayed")) > 1 {
		t.Fatalf("expected HTTP %d replay %q, got %d replay %q", status, replay, res.Status, res.Header.Get("Idempotency-Replayed"))
	}
	if status < 400 {
		if res.Media != "application/json" || !res.Body.IsValid() {
			t.Fatal("missing JSON result")
		}
		return
	}
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	check(t, json.Unmarshal(res.Body, &problem, json.RejectUnknownMembers(true)))
	if res.Media != "application/problem+json" || problem.Status != status || problem.Code == "" || problem.Title == "" ||
		len(res.Header.Values("Location")) != 0 || len(res.Header.Values("Idempotency-Replayed")) != 0 ||
		strings.Contains(string(res.Body), "72500") || status == http.StatusUnauthorized && res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("HTTP %d must be a problem without success metadata", status)
	}
	if status == http.StatusConflict && problem.Code != "version_conflict" ||
		status == http.StatusUnprocessableEntity && problem.Code != "idempotency_payload_mismatch" ||
		status == http.StatusForbidden && problem.Code != "forbidden" {
		t.Fatalf("unexpected HTTP %d problem code %q", status, problem.Code)
	}
}
