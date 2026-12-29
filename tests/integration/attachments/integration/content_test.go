//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func TestUploadContent(t *testing.T) {
	s := newSite(t)
	s.config.Postgres.MaxConns = 1
	bucket := seaweed.Start(t)
	var losePut atomic.Bool
	hold := make(chan func(*http.Response) error, 1)
	proxy := s.storage(t, bucket, func(res *http.Response) error {
		if res.Request.Method == http.MethodPut && losePut.Swap(false) {
			return errors.New("lost reply")
		}
		if res.Request.Method == http.MethodPut {
			select {
			case pause := <-hold:
				return pause(res)
			default:
			}
		}
		return nil
	})
	proxy.Offline.Store(true)
	r := s.start(t)
	key := uuid.New().String()
	first := r.send(t, r.post(t, "author", s.ticket, key, file), 201, "")
	path := first.Header.Get("Location")
	id := strings.TrimPrefix(path, "/v1/uploads/")
	if proxy.Requests.Load() != 0 {
		t.Fatal("startup contacted storage")
	}
	for i := range 2 {
		r.send(t, r.request(t, "author", http.MethodGet, path, ""), 200, "")
		replay := r.send(t, r.post(t, "author", s.ticket, key, file), 201, "")
		if string(replay.Body) != string(first.Body) {
			t.Fatal("outage changed create result")
		}
		r.send(t, r.put(t, id, "abc"), 503, "dependency_unavailable")
		proxy.Offline.Store(false)
		r.send(t, r.put(t, id, "abc"), 204, "")
		if i == 0 {
			id = r.reserve(t)
			proxy.Offline.Store(true)
			r.send(t, r.put(t, id, "abc"), 503, "dependency_unavailable")
			check(t, r.Stop())
			r = s.start(t)
		}
	}
	t.Run("transfer", func(t *testing.T) { r.transfer(t, proxy) })
	t.Run("replay", func(t *testing.T) { r.replayContent(t, proxy) })
	t.Run("lost reply", func(t *testing.T) {
		id := r.reserve(t)
		losePut.Store(true)
		before := proxy.Requests.Load()
		r.send(t, r.put(t, id, "abc"), 503, "dependency_unavailable")
		r.requireOpen(t, id)
		r.send(t, r.put(t, id, "abc"), 204, "")
		if proxy.Requests.Load() != before+3 {
			t.Fatal("expected lost PUT then conditional retry and verification GET")
		}
	})
	t.Run("decision", func(t *testing.T) { r.uploadDecision(t, hold) })
	check(t, r.Stop())
	var object string
	check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&object))
	logs := r.Output() + proxy.Logs.String() + bucket.Logs(t)
	for _, private := range []string{object, bucket.API.AccessKeyID, bucket.API.SecretAccessKey, proxy.Endpoint, "fixture.txt", "ungWv48Bz+pBQUDe", probe.Marker} {
		if strings.Contains(logs, private) {
			t.Fatal("private upload data in logs")
		}
	}
}

func (r *replica) requireOpen(t *testing.T, id string) {
	t.Helper()
	var open bool
	check(t, r.admin.QueryRow(t.Context(), `SELECT state='open'
 FROM app.attachment_upload WHERE upload_id=$1`, id).Scan(&open))
	if !open {
		t.Fatal("rejected upload bound an object")
	}
}

func (r *replica) transfer(t *testing.T, proxy *seaweed.Proxy) {
	id := r.reserve(t)
	before := proxy.Requests.Load()
	for _, subject := range []string{"staff", "other", "foreign"} {
		req := r.request(t, subject, http.MethodPut, "/v1/uploads/"+id+"/content", "long")
		req.Header.Set("Expect", "100-continue")
		var read atomic.Bool
		trace := &httptrace.ClientTrace{Got100Continue: func() { read.Store(true) }}
		got, err := r.client.Do(req.WithContext(httptrace.WithClientTrace(t.Context(), trace)))
		check(t, err)
		check(t, got.Body.Close())
		if read.Load() || !got.Close || got.StatusCode != http.StatusNotFound {
			t.Fatal("unauthorized upload not rejected before body")
		}
	}
	req := r.put(t, id, "abc")
	req.Header.Del("Authorization")
	r.send(t, req, 401, "unauthorized")
	req = r.put(t, id, "abc")
	req.Header.Set("Authorization", "Bearer "+r.issuer.SignAccess(t, map[string]any{"sub": "author", "scope": "attachments.access"}))
	r.send(t, req, 403, "forbidden")
	req = r.put(t, id, "abc")
	req.Header.Set("Content-Encoding", "gzip")
	r.send(t, req, 415, "unsupported_media_type")
	req = r.put(t, id, "abc")
	req.Header.Set("Content-Type", "application/json")
	r.send(t, req, 415, "unsupported_media_type")
	r.send(t, r.put(t, id, "abcd"), 413, "too_large")
	req = r.put(t, id, "abcd")
	req.ContentLength = -1
	r.send(t, req, 413, "too_large")
	r.send(t, r.put(t, id, "ab"), 422, "content_mismatch")
	r.send(t, r.put(t, id, "xyz"), 422, "content_mismatch")
	req = r.put(t, id, "ab")
	req.ContentLength = 3
	if got := probe.SendWith(r.client, req, 4096); got.Err == nil {
		t.Fatal("truncated upload completed")
	}
	r.requireOpen(t, id)
	if proxy.Requests.Load() != before {
		t.Fatal("invalid body reached storage")
	}
	body := probe.Marker + strings.Repeat("\x00\xff", 1<<19)[:(1<<20)-len(probe.Marker)]
	sum := sha256.Sum256([]byte(body))
	metadata := fmt.Sprintf(`{"filename":"fixture.bin","size":1048576,"sha256":%q}`, base64.StdEncoding.EncodeToString(sum[:]))
	first := r.send(t, r.post(t, "author", r.ticket, uuid.New().String(), metadata), 201, "")
	var created api.Created
	check(t, json.Unmarshal(first.Body, &created))
	req = r.put(t, created.UploadID, body)
	req.ContentLength = -1
	r.send(t, req, 204, "")
	var reused atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
	req = r.request(t, "author", http.MethodGet, first.Header.Get("Location"), "")
	got := r.send(t, req.WithContext(httptrace.WithClientTrace(t.Context(), trace)), 200, "")
	var upload api.UploadStatus
	check(t, json.Unmarshal(got.Body, &upload))
	if upload.State != api.Verified || !reused.Load() {
		t.Fatal("full transfer did not verify or left connection unusable")
	}
}

func (r *replica) replayContent(t *testing.T, proxy *seaweed.Proxy) {
	verified := r.upload(t)
	open := r.reserve(t)
	confirmed := r.upload(t)
	before := proxy.Requests.Load()
	proxy.Offline.Store(true)
	defer proxy.Offline.Store(false)
	for _, id := range []string{verified, confirmed} {
		if id == confirmed {
			r.send(t, r.confirm(t, id), 200, "")
			r.ageUpload(t, id)
		}
		r.send(t, r.put(t, id, "abc"), 204, "")
		r.send(t, r.put(t, id, "xyz"), 422, "content_mismatch")
		r.send(t, r.put(t, id, ""), 422, "content_mismatch")
	}
	for _, id := range []string{open, verified} {
		r.ageUpload(t, id)
		for range 2 {
			r.send(t, r.put(t, id, "abc"), 410, "upload_expired")
			r.send(t, r.put(t, id, "xyz"), 410, "upload_expired")
			r.exec(t, "UPDATE app.attachment_upload SET state='expired' WHERE upload_id=$1 AND state<>'expired'", id)
		}
	}
	if proxy.Requests.Load() != before {
		t.Fatal("known result contacted storage")
	}
}

func (r *replica) uploadDecision(t *testing.T, hold chan<- func(*http.Response) error) {
	files, err := s3store.New(r.config.S3)
	check(t, err)
	t.Cleanup(files.CloseIdleConnections)
	for _, scenario := range []string{"revoke", "expire", "concurrent", "cancel", "timeout"} {
		t.Run(scenario, func(t *testing.T) {
			id := r.reserve(t)
			arrived, release := make(chan struct{}, 1), make(chan struct{})
			done := make(chan struct{})
			hold <- func(res *http.Response) error {
				defer close(done)
				arrived <- struct{}{}
				select {
				case <-release:
					return nil
				case <-res.Request.Context().Done():
					return res.Request.Context().Err()
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := r.pending(t, r.put(t, id, "abc").WithContext(ctx))
			select {
			case <-arrived:
			case got := <-result:
				t.Fatalf("no PUT response: %d %v", got.Status, got.Err)
			}
			switch scenario {
			case "revoke":
				r.exec(t, "UPDATE app.ticket_member SET active=false WHERE ticket_id=$1 AND tenant_id=$2", r.ticket, r.tenant)
				close(release)
				expectProblem(t, <-result, 404, "not_found")
				r.exec(t, "UPDATE app.ticket_member SET active=true WHERE ticket_id=$1 AND tenant_id=$2", r.ticket, r.tenant)
			case "expire":
				r.ageUpload(t, id)
				close(release)
				expectProblem(t, <-result, 410, "upload_expired")
			case "concurrent":
				r.send(t, r.put(t, id, "abc"), 204, "")
				close(release)
				if got := <-result; got.Status != 204 {
					t.Fatalf("concurrent caller returned %d", got.Status)
				}
				r.download(t, r.publish(t, id))
				return
			case "timeout":
				expectProblem(t, <-result, 504, "timeout")
			case "cancel":
				cancel()
				if got := <-result; !errors.Is(got.Err, context.Canceled) {
					t.Fatal("expected cancelled request")
				}
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("storage request still running")
				}
			}
			r.requireOpen(t, id)
			var key string
			check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&key))
			body, err := files.ReadVerified(t.Context(), s3store.Object{
				Key: key, Size: 3, SHA256: sha256.Sum256([]byte("abc")),
			}, 3)
			check(t, err)
			if string(body) != "abc" {
				t.Fatal("unbound object unavailable for reconciliation")
			}
		})
	}
}

func TestLatePut(t *testing.T) {
	site := newSite(t)
	bucket := seaweed.Start(t)
	cfg := cleanupConfig(t, site.database, bucket)
	cfg.DeleteObjects = true
	worker := openCleanup(t, cfg)
	again := openCleanup(t, cfg)
	arrived, release := make(chan struct{}), make(chan struct{})
	proxy := bucket.ProxyBefore(t, func(req *http.Request) {
		if req.Method == http.MethodPut {
			close(arrived)
			select {
			case <-release:
			case <-req.Context().Done():
			}
		}
	}, nil)
	site.useStorage(t, bucket, proxy)
	r := site.start(t)
	id := r.reserve(t)
	var file object
	file.body = "abc"
	check(t, site.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&file.key))
	reply := r.pending(t, r.put(t, id, file.body))
	select {
	case <-arrived:
	case got := <-reply:
		t.Fatalf("PUT did not reach storage: %d", got.Status)
	}
	r.ageUpload(t, id)
	for i := range 2 {
		if i > 0 {
			site.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now() WHERE upload_id=$1", id)
		}
		report, err := worker.Run(t.Context(), 1)
		check(t, err)
		if report.Deleted != 1 {
			t.Fatal("cleanup failed to delete before PUT")
		}
	}
	file.expect(t, bucket, false)
	close(release)
	expectProblem(t, <-reply, 410, "upload_expired")
	file.expect(t, bucket, true)
	r.send(t, r.confirm(t, id), 410, "upload_expired")
	site.exec(t, "UPDATE app.attachment_upload SET next_cleanup_at=now() WHERE upload_id=$1", id)
	result, err := again.Run(t.Context(), 1)
	check(t, err)
	if result.Deleted != 1 {
		t.Fatal("lost late write after restart")
	}
	file.expect(t, bucket, false)
	check(t, r.Stop())
}
