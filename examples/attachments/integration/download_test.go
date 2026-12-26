//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"maps"
	"net/http"
	"strings"
	"testing"
	"uuid"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/examples/attachments/internal/api"
	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

func (r *replica) publish(t *testing.T, id string) string {
	t.Helper()
	got := r.send(t, r.confirm(t, id), 200, "")
	var attachment api.Attachment
	check(t, json.Unmarshal(got.Body, &attachment))
	return attachment.AttachmentPath
}

func TestDownload(t *testing.T) {
	s := newSite(t)
	s.config.Postgres.MaxConns = 1
	bucket := seaweed.Start(t)
	hold := make(chan func(*http.Response) error, 1)
	proxy := s.storage(t, bucket, func(res *http.Response) error {
		if res.Request.Method == http.MethodGet && res.Request.URL.Query().Has("versionId") {
			res.Header.Set("X-Amz-Meta-Private", probe.Marker)
			select {
			case pause := <-hold:
				return pause(res)
			default:
			}
		}
		return nil
	})
	r := s.start(t)
	id := r.upload(t)
	path := r.publish(t, id)
	r.ageUpload(t, id)
	var key, version string
	check(t, r.admin.QueryRow(t.Context(), "SELECT object_key,version_id FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&key, &version))
	files, err := s3store.New(s.config.S3)
	check(t, err)
	defer files.CloseIdleConnections()
	newer, err := files.PutVerified(t.Context(), key, []byte("xyz"))
	check(t, err)
	if newer.VersionID == version {
		t.Fatal("expected a distinct current version")
	}
	r.download(t, path)
	t.Run("access", func(t *testing.T) { r.downloadAccess(t, path, id, proxy) })
	t.Run("recheck", func(t *testing.T) { r.downloadRecheck(t, path, id, hold) })
	t.Run("outage", func(t *testing.T) {
		proxy.Offline.Store(true)
		got := r.send(t, r.request(t, "staff", http.MethodGet, path, ""), 503, "dependency_unavailable")
		noAttachment(t, got)
		r.send(t, r.request(t, "author", http.MethodGet, "/v1/uploads/"+id, ""), 200, "")
		ready := probe.SendWith(r.client, r.request(t, "", http.MethodGet, "/readyz", ""), 4096)
		if ready.Status != 200 || ready.Err != nil {
			t.Fatalf("readiness during outage: %d %v", ready.Status, ready.Err)
		}
		proxy.Offline.Store(false)
		r.download(t, path)
	})
	type diagnostic struct {
		Level  string `json:"level"`
		Reason string `json:"reason"`
		Stage  string `json:"stage"`
	}
	want := make(map[diagnostic]int)
	t.Run("invalid reference", func(t *testing.T) {
		bad := r.upload(t)
		path := r.publish(t, bad)
		r.exec(t, "UPDATE app.attachment_upload SET object_key=$2 WHERE upload_id=$1", bad, "/"+probe.Marker)
		before := proxy.Requests.Load()
		noAttachment(t, r.send(t, r.request(t, "staff", http.MethodGet, path, ""), 503, "dependency_unavailable"))
		if proxy.Requests.Load() != before {
			t.Fatal("invalid reference reached storage")
		}
		want[diagnostic{Level: "ERROR", Reason: "integrity_failure", Stage: "reference_validation"}]++
	})
	t.Run("integrity", func(t *testing.T) {
		wrong := r.reserve(t)
		var target string
		check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", wrong).Scan(&target))
		v, err := files.PutVerified(t.Context(), target, []byte("xyz"))
		check(t, err)
		r.exec(t, `UPDATE app.attachment_upload SET state='verified',version_id=$2,size=expected_size,
 sha256=expected_sha256 WHERE upload_id=$1`, wrong, v.VersionID)
		noAttachment(t, r.send(t, r.request(t, "staff", http.MethodGet, r.publish(t, wrong), ""), 503, "dependency_unavailable"))
		want[diagnostic{Level: "ERROR", Reason: "integrity_failure", Stage: "object_verification"}]++
	})
	t.Run("missing", func(t *testing.T) {
		worker := bucket.Client(bucket.Worker)
		for _, missing := range []string{id, r.upload(t)} {
			saved := r.publish(t, missing)
			var k, v string
			check(t, r.admin.QueryRow(t.Context(), "SELECT object_key,version_id FROM app.attachment_upload WHERE upload_id=$1", missing).Scan(&k, &v))
			if _, err := worker.DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(seaweed.Bucket), Key: &k, VersionId: &v,
			}); err != nil {
				t.Fatalf("delete version: %T", err)
			}
			noAttachment(t, r.send(t, r.request(t, "staff", http.MethodGet, saved, ""), 503, "dependency_unavailable"))
			want[diagnostic{Level: "ERROR", Reason: "missing_version"}]++
		}
		body, err := files.ReadVerified(t.Context(), newer, 3)
		check(t, err)
		if string(body) != "xyz" {
			t.Fatal("lost newer version")
		}
	})
	t.Run("delivery", r.slowDownload)
	check(t, r.Stop())
	output := r.Output()
	counts := make(map[diagnostic]int)
	for line := range strings.SplitSeq(output, "\n") {
		if !strings.Contains(line, `"msg":"attachment download"`) {
			continue
		}
		var event diagnostic
		check(t, json.Unmarshal([]byte(line), &event))
		if event.Reason != "binding_changed" {
			counts[event]++
		}
	}
	if !maps.Equal(counts, want) {
		t.Fatal("unexpected download diagnostic stages or counts")
	}
	logs := output + proxy.Logs.String() + bucket.Logs(t)
	if !strings.Contains(logs, "/v1/tickets/{ticketID}/attachments/{attachmentID}/content") {
		t.Fatal("missing download route")
	}
	for _, private := range []string{key, version, path, newer.VersionID, proxy.Endpoint, "fixture.txt", "ungWv48Bz+pBQUDe", probe.Marker} {
		if strings.Contains(logs, private) {
			t.Fatal("private attachment data in logs")
		}
	}
}

func noAttachment(t *testing.T, got probe.HTTPResult) {
	t.Helper()
	if got.Header.Get("Content-Disposition") != "" || got.Header.Get("Content-Range") != "" ||
		got.Header.Get("Location") != "" || got.Media == "application/octet-stream" || strings.Contains(string(got.Body), "abc") {
		t.Fatal("disclosed attachment on failure")
	}
}

func (r *replica) download(t *testing.T, path string) {
	t.Helper()
	for _, mode := range []string{"GET", "HEAD", "Range"} {
		req := r.request(t, "staff", http.MethodGet, path, "")
		want := "abc"
		switch mode {
		case "HEAD":
			req.Method, want = http.MethodHead, ""
		case "Range":
			req.Header.Set("Range", "bytes=0-0")
		}
		got := probe.SendWith(r.client, req, 4096)
		check(t, got.Err)
		if got.Status != 200 || got.Media != "application/octet-stream" || got.Header.Get("Content-Length") != "3" ||
			got.Header.Get("Content-Disposition") != `attachment; filename="attachment.bin"` ||
			got.Header.Get("Cache-Control") != "no-store" || got.Header.Get("X-Content-Type-Options") != "nosniff" ||
			got.Header.Get("Content-Range") != "" || got.Header.Get("X-Amz-Version-Id") != "" ||
			got.Header.Values("X-Amz-Meta-Private") != nil || string(got.Body) != want {
			t.Fatalf("%s: wrong confirmed bytes or headers, status %d", mode, got.Status)
		}
	}
}

func (r *replica) downloadAccess(t *testing.T, path, id string, proxy *seaweed.Proxy) {
	open, verified, expired := r.reserve(t), r.upload(t), r.upload(t)
	r.ageUpload(t, expired)
	r.exec(t, "UPDATE app.attachment_upload SET state='expired' WHERE upload_id=$1", expired)
	r.exec(t, "UPDATE app.ticket_member SET role='staff' WHERE tenant_id=$1", r.foreign)
	before := proxy.Requests.Load()
	req := r.request(t, "", http.MethodGet, path, "")
	r.send(t, req, 401, "unauthorized")
	req.Header.Set("Authorization", "Bearer "+r.issuer.SignAccess(t, map[string]any{"sub": "staff", "scope": "uploads.write"}))
	r.send(t, req, 403, "forbidden")
	for _, bad := range []string{strings.Replace(path, r.ticket, "bad", 1), strings.Replace(path, id, "bad", 1), path + "?version=other"} {
		r.send(t, r.request(t, "staff", http.MethodGet, bad, ""), 400, "invalid_request")
	}
	missing := strings.Replace(path, id, uuid.New().String(), 1)
	ref := r.send(t, r.request(t, "staff", http.MethodGet, missing, ""), 404, "not_found")
	for _, pair := range [][2]string{
		{"author", path},
		{"foreign", path},
		{"other", path},
		{"staff", strings.Replace(path, r.ticket, r.second, 1)},
		{"staff", strings.Replace(path, id, open, 1)},
		{"staff", strings.Replace(path, id, verified, 1)},
		{"staff", strings.Replace(path, id, expired, 1)},
	} {
		req := r.request(t, pair[0], http.MethodGet, pair[1], "")
		got := r.send(t, req, 404, "not_found")
		noAttachment(t, got)
		if string(got.Body) != string(ref.Body) {
			t.Fatal("refusal differs from absent resource")
		}
	}
	req = r.request(t, "foreign", http.MethodGet, path, "")
	req.Header.Set("Range", "bytes=0-0")
	noAttachment(t, r.send(t, req, 404, "not_found"))
	head := probe.SendWith(r.client, r.request(t, "foreign", http.MethodHead, path, ""), 4096)
	check(t, head.Err)
	noAttachment(t, head)
	if head.Status != 404 || len(head.Body) != 0 || proxy.Requests.Load() != before {
		t.Fatal("protected resource reached storage or HEAD revealed a file")
	}
}

func (r *replica) downloadRecheck(t *testing.T, path, id string, hold chan<- func(*http.Response) error) {
	for _, scenario := range []string{"revoke", "unavailable", "rebind"} {
		t.Run(scenario, func(t *testing.T) {
			arrived, release := make(chan struct{}), make(chan struct{})
			hold <- func(res *http.Response) error {
				close(arrived)
				select {
				case <-release:
					return nil
				case <-res.Request.Context().Done():
					return res.Request.Context().Err()
				}
			}
			result := r.pending(t, r.request(t, "staff", http.MethodGet, path, ""))
			select {
			case <-arrived:
			case got := <-result:
				t.Fatalf("no version read: %d %v", got.Status, got.Err)
			}
			r.send(t, r.request(t, "author", http.MethodGet, "/v1/uploads/"+id, ""), 200, "")
			const member = "UPDATE app.ticket_member SET active=$1 WHERE tenant_id=$2 AND ticket_id=$3 AND role='staff'"
			switch scenario {
			case "revoke":
				r.exec(t, member, false, r.tenant, r.ticket)
				defer r.exec(t, member, true, r.tenant, r.ticket)
			case "unavailable":
				r.exec(t, "REVOKE SELECT (active) ON app.ticket_member FROM attachments_app")
				defer r.exec(t, "GRANT SELECT (active) ON app.ticket_member TO attachments_app")
			case "rebind":
				r.exec(t, "UPDATE app.attachment_upload SET object_key=object_key||'/new' WHERE upload_id=$1", id)
				defer r.exec(t, "UPDATE app.attachment_upload SET object_key=left(object_key,-4) WHERE upload_id=$1", id)
			}
			close(release)
			got := <-result
			noAttachment(t, got)
			if scenario == "revoke" {
				expectProblem(t, got, 404, "not_found")
				r.send(t, r.request(t, "staff", http.MethodGet, path, ""), 404, "not_found")
			} else {
				expectProblem(t, got, 503, "dependency_unavailable")
			}
		})
	}
}
