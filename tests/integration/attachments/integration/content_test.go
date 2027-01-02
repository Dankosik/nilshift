//go:build integration

package integration_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
)

func testUploadContent(t *testing.T, db database, bucket *seaweed.Server) {
	s := newSite(t, db)
	s.config.Postgres.MaxConns = 1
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
	r := s.start(t)
	if proxy.Requests.Load() != 0 {
		t.Fatal("startup contacted storage")
	}
	id := r.reserve(t)
	var key string
	check(t, r.admin.QueryRow(t.Context(), "SELECT object_key FROM app.attachment_upload WHERE upload_id=$1", id).Scan(&key))
	foreign := r.request(t, "foreign", http.MethodPut, "/v1/uploads/"+id+"/content", "abc")
	foreign.Header.Set("Expect", "100-continue")
	var read atomic.Bool
	trace := &httptrace.ClientTrace{Got100Continue: func() { read.Store(true) }}
	response, err := r.client.Do(foreign.WithContext(httptrace.WithClientTrace(t.Context(), trace)))
	check(t, err)
	check(t, response.Body.Close())
	if read.Load() || !response.Close || response.StatusCode != http.StatusNotFound {
		t.Fatal("expected rejection before reading a foreign upload")
	}
	tooLarge := r.put(t, id, "abcd")
	tooLarge.ContentLength = -1
	r.send(t, tooLarge, 413, "too_large")
	if proxy.Requests.Load() != 0 {
		t.Fatal("oversized chunked upload reached storage")
	}
	t.Run("lost reply", func(t *testing.T) {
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
	logs := r.Output() + proxy.Logs.String() + bucket.Logs(t)
	for _, private := range []string{key, bucket.API.AccessKeyID, bucket.API.SecretAccessKey, proxy.Endpoint, "fixture.txt", "ungWv48Bz+pBQUDe", probe.Marker} {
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

func testLatePut(t *testing.T, db database, bucket *seaweed.Server) {
	site := newSite(t, db)
	cfg := cleanupConfig(t, site.database, bucket)
	cfg.DeleteObjects = true
	runBatch := openCleanup(t, cfg)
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
		report, err := runBatch(t.Context(), 1)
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
	result, err := again(t.Context(), 1)
	check(t, err)
	if result.Deleted != 1 {
		t.Fatal("lost late write after restart")
	}
	file.expect(t, bucket, false)
	check(t, r.Stop())
}
