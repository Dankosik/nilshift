//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func (r *replica) publish(t *testing.T, id string) string {
	t.Helper()
	got := r.send(t, r.confirm(t, id), 200, "")
	var attachment api.Attachment
	check(t, json.Unmarshal(got.Body, &attachment))
	return attachment.AttachmentPath
}

func testDownload(t *testing.T, db database, bucket *seaweed.Server) {
	s := newSite(t, db)
	s.config.Postgres.MaxConns = 1
	hold := make(chan func(*http.Response) error, 1)
	proxy := s.storage(t, bucket, func(res *http.Response) error {
		if res.Request.Method == http.MethodGet {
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
	var key string
	check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&key))
	files, err := s3store.New(s.config.S3)
	check(t, err)
	defer files.CloseIdleConnections()
	if _, err := files.PutVerified(t.Context(), key, []byte("xyz")); !errors.Is(err, s3store.ErrIntegrity) {
		t.Fatalf("expected collision: %v", err)
	}
	r.download(t, path)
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
		_, err := files.PutVerified(t.Context(), target, []byte("xyz"))
		check(t, err)
		r.send(t, r.put(t, wrong, "abc"), 503, "dependency_unavailable")
		r.requireOpen(t, wrong)
		r.verifyUpload(t, wrong)
		noAttachment(t, r.send(t, r.request(t, "staff", http.MethodGet, r.publish(t, wrong), ""), 503, "dependency_unavailable"))
		want[diagnostic{Level: "ERROR", Reason: "integrity_failure", Stage: "object_verification"}]++
	})
	t.Run("missing", func(t *testing.T) {
		worker := bucket.Client(bucket.Worker)
		for _, missing := range []string{id, r.upload(t)} {
			saved := r.publish(t, missing)
			var k string
			check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", missing).Scan(&k))
			if _, err := worker.DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(seaweed.Bucket), Key: &k,
			}); err != nil {
				t.Fatalf("delete object: %T", err)
			}
			noAttachment(t, r.send(t, r.request(t, "staff", http.MethodGet, saved, ""), 503, "dependency_unavailable"))
			want[diagnostic{Level: "ERROR", Reason: "missing_object"}]++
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
	for _, private := range []string{key, path, proxy.Endpoint, "fixture.txt", "ungWv48Bz+pBQUDe", probe.Marker} {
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
				t.Fatalf("no object read: %d %v", got.Status, got.Err)
			}
			r.send(t, r.request(t, "author", http.MethodGet, "/v1/uploads/"+id, ""), 200, "")
			const member = "UPDATE app.ticket_member SET active=$1 WHERE tenant_id=$2 AND ticket_id=$3 AND role='staff'"
			switch scenario {
			case "revoke":
				r.exec(t, member, false, r.tenant, r.ticket)
				t.Cleanup(func() { r.cleanupExec(t, member, true, r.tenant, r.ticket) })
			case "unavailable":
				r.exec(t, "REVOKE SELECT (active) ON app.ticket_member FROM attachments_app")
				t.Cleanup(func() { r.cleanupExec(t, "GRANT SELECT (active) ON app.ticket_member TO attachments_app") })
			case "rebind":
				r.exec(t, "UPDATE app.attachment_upload SET object_key=object_key||'/new' WHERE upload_id=$1", id)
				t.Cleanup(func() {
					r.cleanupExec(t, "UPDATE app.attachment_upload SET object_key=left(object_key,-4) WHERE upload_id=$1", id)
				})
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
