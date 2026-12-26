//go:build integration

package integration_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/examples/attachments/internal/cleanup"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

type journeyUpload struct {
	api.Created
	object
	operation, request, status, download string
}

func (s *journeySignals) reserve(t *testing.T, r *replica) journeyUpload {
	t.Helper()
	u := journeyUpload{operation: uuid.New().String(), body: rand.Text()}
	sum := sha256.Sum256([]byte(u.body))
	file := api.UploadRequest{Filename: rand.Text() + ".txt", Size: int64(len(u.body)), Sha256: base64.StdEncoding.EncodeToString(sum[:])}
	s.private = append(s.private, u.operation, u.body, file.Filename, file.Sha256, hex.EncodeToString(sum[:]))
	data, err := json.Marshal(file)
	check(t, err)
	u.request = string(data)
	req := r.post(t, "author", r.ticket, u.operation, u.request)
	s.private = append(s.private, strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer "))
	got := r.send(t, req, 201, "")
	check(t, json.Unmarshal(got.Body, &u.Created, json.RejectUnknownMembers(true)))
	u.status = got.Header.Get("Location")
	u.download = "/v1/tickets/" + r.ticket + "/attachments/" + u.UploadID + "/content"
	if u.status != "/v1/uploads/"+u.UploadID || u.UploadPath != u.status+"/content" || u.ExpiresAt.IsZero() {
		t.Fatal("invalid reservation")
	}
	return u
}

func (s *journeySignals) upload(t *testing.T, r *replica) journeyUpload {
	t.Helper()
	u := s.reserve(t, r)
	r.send(t, r.put(t, u.UploadID, u.body), 204, "")
	check(t, r.admin.QueryRow(t.Context(), `SELECT object_key,version_id FROM app.attachment_upload
 WHERE upload_id=$1 AND state='verified' AND sha256=sha256($2::bytea) AND expires_at=$3`, u.UploadID, []byte(u.body), u.ExpiresAt).Scan(&u.key, &u.id))
	s.private = append(s.private, u.key, u.id)
	r.send(t, r.request(t, "staff", http.MethodGet, u.download, ""), 404, "not_found")
	return u
}

func (u journeyUpload) lostConfirmation(t *testing.T, r *replica) time.Time {
	t.Helper()
	confirm := r.confirm(t, u.UploadID)
	reply := make(chan probe.HTTPResult, 1)
	release := make(chan struct{})
	defer close(release)
	proxy := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		upstream := req.Clone(req.Context())
		upstream.URL = confirm.URL
		upstream.Host, upstream.RequestURI = confirm.URL.Host, ""
		reply <- probe.SendWith(r.client, upstream, 4096)
		<-release
		panic(http.ErrAbortHandler)
	}))
	proxy.StartTLS()
	req := confirm.Clone(t.Context())
	var err error
	req.URL, err = url.Parse(proxy.URL + req.URL.Path)
	check(t, err)
	client := proxy.Client()
	client.Timeout = 8 * time.Second
	lost := make(chan probe.HTTPResult, 1)
	go func() { lost <- probe.SendWith(client, req, 4096) }()
	select {
	case got := <-reply:
		check(t, got.Err)
		var result api.Attachment
		check(t, json.Unmarshal(got.Body, &result, json.RejectUnknownMembers(true)))
		if got.Status != 200 || result.AttachmentID != u.UploadID || result.AttachmentPath != u.download {
			t.Fatal("incorrect first confirmation at proxy")
		}
	case <-lost:
		t.Fatal("client returned before the proxy received confirmation")
	}
	at := r.confirmedAt(t, u.UploadID, u.id)
	release <- struct{}{}
	if got := <-lost; got.Status != 0 || !errors.Is(got.Err, io.EOF) {
		t.Fatal("expected disconnect without an HTTP response")
	}
	return at
}

func (u journeyUpload) replay(t *testing.T, r *replica, at time.Time) {
	t.Helper()
	got := r.send(t, r.request(t, "author", http.MethodGet, u.status, ""), 200, "")
	var status api.UploadStatus
	check(t, json.Unmarshal(got.Body, &status, json.RejectUnknownMembers(true)))
	got = r.send(t, r.post(t, "author", r.ticket, u.operation, u.request), 201, "")
	var created api.Created
	check(t, json.Unmarshal(got.Body, &created, json.RejectUnknownMembers(true)))
	if status.State != "confirmed" || status.UploadID != u.UploadID || !status.ExpiresAt.Equal(u.ExpiresAt) ||
		got.Header.Get("Location") != u.status || created != u.Created {
		t.Fatal("reservation or status changed on replay")
	}
	got = r.send(t, r.confirm(t, u.UploadID), 200, "")
	var confirmed api.Attachment
	check(t, json.Unmarshal(got.Body, &confirmed, json.RejectUnknownMembers(true)))
	if confirmed.AttachmentID != u.UploadID || confirmed.AttachmentPath != u.download || !r.confirmedAt(t, u.UploadID, u.id).Equal(at) {
		t.Fatal("confirmation replay changed the decision")
	}
}

func (u journeyUpload) read(t *testing.T, r *replica) {
	t.Helper()
	got := probe.SendWith(r.client, r.request(t, "staff", http.MethodGet, u.download, ""), 4096)
	check(t, got.Err)
	if got.Status != 200 || string(got.Body) != u.body || got.Media != "application/octet-stream" ||
		got.Header.Get("Content-Disposition") != `attachment; filename="attachment.bin"` ||
		got.Header.Get("X-Content-Type-Options") != "nosniff" || got.Header.Get("Cache-Control") != "no-store" {
		t.Fatal("expected private download of original bytes")
	}
}

func (u journeyUpload) permissions(t *testing.T, r *replica) {
	t.Helper()
	u.read(t, r)
	r.exec(t, `UPDATE app.ticket_member SET role='staff' WHERE tenant_id=$1 AND ticket_id=$2 AND role='author'`, r.tenant, r.other)
	for _, subject := range []string{"foreign", "other"} {
		r.send(t, r.request(t, subject, http.MethodGet, u.download, ""), 404, "not_found")
		r.send(t, r.request(t, subject, http.MethodGet, u.status, ""), 404, "not_found")
		r.send(t, r.request(t, subject, http.MethodPost, u.status+"/confirm", ""), 404, "not_found")
	}
	const access = `UPDATE app.ticket_member SET active=$3 WHERE tenant_id=$1 AND ticket_id=$2`
	r.exec(t, access, r.tenant, r.ticket, false)
	r.send(t, r.request(t, "staff", http.MethodGet, u.download, ""), 404, "not_found")
	r.send(t, r.request(t, "author", http.MethodGet, u.status, ""), 404, "not_found")
	r.send(t, r.confirm(t, u.UploadID), 404, "not_found")
	r.send(t, r.post(t, "author", r.ticket, u.operation, u.request), 404, "not_found")
	r.exec(t, access, r.tenant, r.ticket, true)
	u.read(t, r)
}

func journeyVersions(t *testing.T, bucket *seaweed.Server, key string, want ...string) {
	t.Helper()
	page, err := bucket.Client(bucket.Worker).ListObjectVersions(t.Context(), &s3.ListObjectVersionsInput{
		Bucket: aws.String(seaweed.Bucket), Prefix: &key,
	})
	if err != nil || aws.ToBool(page.IsTruncated) || len(page.DeleteMarkers) != 0 || len(page.Versions) != len(want) {
		t.Fatalf("unexpected version list, want %d versions: %T", len(want), err)
	}
	for i, v := range page.Versions {
		if aws.ToString(v.Key) != key || aws.ToString(v.VersionId) != want[i] || aws.ToBool(v.IsLatest) != (i == 0) {
			t.Fatal("wrong version or current pointer")
		}
	}
}

func (s *journeySignals) cleaner(t *testing.T, site *site, cfg cleanup.Config) func(string) {
	t.Helper()
	dir := t.TempDir()
	bin := dir + "/worker"
	if output, err := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", bin, "../cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("worker build: %v %s", err, output)
	}
	cfg.DeleteVersions = true
	data, err := json.Marshal(cfg)
	check(t, err)
	path := dir + "/worker.yaml"
	check(t, os.WriteFile(path, data, 0o600))
	return func(predicate string) {
		t.Helper()
		p := probe.StartProcess(t, probe.ProcessConfig{Stdout: &s.worker, Stderr: &s.worker}, bin, "-f", path)
		pgtest.AwaitSQLWhileRunning(t, site.admin, p, 20*time.Second, 25*time.Millisecond, predicate)
		check(t, p.Stop())
	}
}

func TestAttachmentJourney(t *testing.T) {
	site := newSite(t)
	bucket := seaweed.Start(t)
	gate := site.cluster.Gate(t, "attachments_app")
	site.config.Postgres = gate.Config
	var signals journeySignals
	site.config.Telemetry = signals.collector(t)
	transport, ok := site.client.Transport.(*http.Transport)
	if !ok {
		t.Fatal("missing TLS transport")
	}
	site.client.Transport = journeyTransport{transport, &signals.replies}
	var interrupt, interrupted atomic.Bool
	proxy := site.storage(t, bucket, func(res *http.Response) error {
		q := res.Request.URL.Query()
		if q.Get("key-marker") != "" && q.Get("version-id-marker") != "" && interrupt.Load() {
			interrupted.Store(true)
			return errors.New("list continuation interrupted")
		}
		return nil
	})
	cfg := cleanupConfig(t, site.database, bucket)
	cfg.Telemetry = site.config.Telemetry
	cfg.S3.Endpoint, cfg.S3.CAFile = proxy.Endpoint, proxy.CAFile
	clean := signals.cleaner(t, site, cfg)
	lifetime := site.config.UploadLifetimeSeconds
	site.config.UploadLifetimeSeconds = 6
	r := site.start(t)
	a, b := signals.upload(t, r), signals.upload(t, r)
	at := a.lostConfirmation(t, r)
	pgtest.AwaitSQL(t, site.admin, 10*time.Second, 50*time.Millisecond, `SELECT count(*)=2 FROM app.attachment_upload WHERE expires_at<=clock_timestamp()`)
	report, err := openCleanup(t, cfg).Run(t.Context(), 8)
	check(t, err)
	if !report.Complete || report.Discrepancies != 0 || report.Deleted != 0 || len(report.Candidates) != 1 ||
		report.Candidates[0].Key != b.key || report.Candidates[0].VersionID != b.id {
		t.Fatal("report should select only the abandoned version")
	}
	b.expect(t, bucket, true)
	clean(`SELECT EXISTS(SELECT FROM app.river_job WHERE state='completed')
 AND (SELECT deleting AND key_marker IS NULL FROM app.attachment_scan)`)
	b.expect(t, bucket, false)
	site.client.CloseIdleConnections()
	site.client = &http.Client{Timeout: site.client.Timeout, CheckRedirect: site.client.CheckRedirect, Transport: journeyTransport{transport.Clone(), &signals.replies}}
	t.Cleanup(site.client.CloseIdleConnections)
	a.replay(t, r, at)
	site.count(t, 2)
	signals.stop(t, r)
	site.config.UploadLifetimeSeconds = lifetime
	r = site.start(t)
	c := signals.upload(t, r)
	committed := r.interruptConfirmation(t, gate, c.UploadID, c.id)
	c.replay(t, r, committed)
	extra, late := uploadObject(t, bucket, a.key), uploadObject(t, bucket, b.key)
	signals.private = append(signals.private, extra.id, extra.body, late.id, late.body)
	journeyVersions(t, bucket, a.key, extra.id, a.id)
	a.permissions(t, r)
	interrupt.Store(true)
	clean(`SELECT EXISTS(SELECT FROM app.river_job WHERE errors[1]->>'error'='attachment_list_failure')`)
	interrupt.Store(false)
	if !interrupted.Load() {
		t.Fatal("never observed both continuation markers")
	}
	clean(`SELECT EXISTS(SELECT FROM app.river_job WHERE state='completed' AND errors[1]->>'error'='attachment_list_failure')
 AND (SELECT deleting AND key_marker IS NULL FROM app.attachment_scan)`)
	a.expect(t, bucket, true)
	extra.expect(t, bucket, false)
	late.expect(t, bucket, false)
	journeyVersions(t, bucket, a.key, a.id)
	journeyVersions(t, bucket, b.key)
	r.send(t, r.confirm(t, b.UploadID), 410, "upload_expired")
	pending := signals.reserve(t, r)
	first, second := signals.upload(t, r), signals.upload(t, r)
	proxy.Offline.Store(true)
	for i, verified := range []journeyUpload{first, second} {
		before := proxy.Requests.Load()
		if i > 0 {
			signals.stop(t, r)
			r = site.start(t)
		}
		ready := probe.SendWith(r.client, r.request(t, "", http.MethodGet, "/readyz", ""), 4096)
		if ready.Err != nil || ready.Status != 200 {
			t.Fatal("unready during storage outage")
		}
		a.replay(t, r, at)
		r.send(t, r.put(t, verified.UploadID, verified.body), 204, "")
		r.send(t, r.put(t, verified.UploadID, rand.Text()), 422, "content_mismatch")
		got := r.send(t, r.confirm(t, verified.UploadID), 200, "")
		var confirmed api.Attachment
		check(t, json.Unmarshal(got.Body, &confirmed, json.RejectUnknownMembers(true)))
		if confirmed.AttachmentID != verified.UploadID || confirmed.AttachmentPath != verified.download {
			t.Fatal("wrong confirmation during storage outage")
		}
		r.confirmedAt(t, verified.UploadID, verified.id)
		if proxy.Requests.Load() != before {
			t.Fatal("local operations required storage")
		}
		r.send(t, r.put(t, pending.UploadID, pending.body), 503, "dependency_unavailable")
		r.requireOpen(t, pending.UploadID)
		r.send(t, r.request(t, "staff", http.MethodGet, a.download, ""), 503, "dependency_unavailable")
	}
	proxy.Offline.Store(false)
	r.send(t, r.put(t, pending.UploadID, pending.body), 204, "")
	r.send(t, r.confirm(t, pending.UploadID), 200, "")
	pending.read(t, r)
	a.read(t, r)
	signals.stop(t, r)
	site.config.AcceptUploads = false
	r = site.start(t)
	r.send(t, r.post(t, "author", r.ticket, uuid.New().String(), a.request), 503, "unavailable")
	a.replay(t, r, at)
	a.read(t, r)
	site.count(t, 6)
	signals.stop(t, r)
	signals.verify(t, site, bucket, proxy)
}
