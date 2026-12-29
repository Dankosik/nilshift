package web_test

import (
	"bytes"
	"context"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestServerCleansMultipartTempFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		abort bool
	}{{name: "completed"}, {name: "aborted_after_commit", abort: true}} {
		t.Run(tc.name, func(t *testing.T) {
			discardLogs(t)
			dir := t.TempDir()
			t.Setenv("TMPDIR", dir)
			var body bytes.Buffer
			multipartBody := multipart.NewWriter(&body)
			file, err := multipartBody.CreateFormFile("file", "upload.txt")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.WriteString(file, "upload contents"); err != nil {
				t.Fatal(err)
			}
			if err := multipartBody.Close(); err != nil {
				t.Fatal(err)
			}
			var spilled atomic.Bool
			c := config()
			c.MaxBytes = 4096
			c.TimeoutMillis = 2000
			serve := mountConfig(t, c, nil, func(mux *http.ServeMux) {
				policy := &web.ActorPolicy[struct{}]{
					Authorize: func(context.Context) (struct{}, error) { return struct{}{}, nil },
					Problem:   func(_ context.Context, w http.ResponseWriter, err error) { web.Error(w, err) },
				}
				mux.Handle("POST /upload", policy.Route().Protect(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if err := r.ParseMultipartForm(0); err != nil {
						t.Errorf("valid multipart upload rejected: %v", err)
						return
					}
					entries, err := os.ReadDir(dir)
					if err != nil || len(entries) != 1 {
						t.Errorf("multipart parsing did not spill to disk: %v, %v", entries, err)
						return
					}
					spilled.Store(true)
					w.WriteHeader(http.StatusNoContent)
					if tc.abort {
						panic("abort response after multipart parsing")
					}
				})))
			})
			server := httptest.NewTestServer(t, serve)
			web.ConfigureServerForTest(server.Config, c.Server())
			server.Start()
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/upload", &body)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", multipartBody.FormDataContentType())
			resp, err := server.Client().Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if tc.abort && err == nil || !tc.abort && (err != nil || resp.StatusCode != http.StatusNoContent) {
				t.Fatalf("multipart response = %v, error = %v", resp, err)
			}
			server.Close()
			if entries, err := os.ReadDir(dir); !spilled.Load() || err != nil || len(entries) != 0 {
				t.Fatalf("multipart file cleanup failed: spilled=%t entries=%v err=%v", spilled.Load(), entries, err)
			}
		})
	}
}
