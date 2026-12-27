package fileflow_test

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
)

func attach(t *testing.T, handler http.HandlerFunc) *fileflow.Files {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/secret", []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := s3store.Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "acts", CAFile: dir + "/ca", AccessKeyIDFile: dir + "/secret", SecretAccessKeyFile: dir + "/secret", RequestTimeoutMillis: 1000}
	var files *fileflow.Files
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		files, err = fileflow.Attach(scope, cfg, fileflow.Limits{PutBytes: 4, ReadBytes: 8, BindReserve: time.Second})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := resources.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	return files
}

func TestReadAfterAccessChange(t *testing.T) {
	files := attach(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("versionId") != "v1" {
			t.Error("wrong version")
		}
		w.Header().Set("X-Amz-Version-Id", "v1")
		_, _ = w.Write([]byte("signed"))
	})
	denied := errors.New("access revoked")
	original := s3store.ObjectVersion{Key: "acts/1", VersionID: "v1", Size: 6, SHA256: sha256.Sum256([]byte("signed"))}
	for _, tc := range []struct {
		name string
		want error
	}{
		{"ok", nil}, {"denied", denied}, {"key", fileflow.ErrBindingChanged}, {"version", fileflow.ErrBindingChanged}, {"size", fileflow.ErrBindingChanged}, {"checksum", fileflow.ErrBindingChanged}, {"cancelled", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			body, err := files.ReadAuthorized(ctx, func(context.Context) (s3store.ObjectVersion, error) {
				calls++
				v := original
				if calls == 2 {
					switch tc.name {
					case "denied":
						return v, denied
					case "key":
						v.Key = "acts/2"
					case "version":
						v.VersionID = "v2"
					case "size":
						v.Size++
					case "checksum":
						v.SHA256[0]++
					case "cancelled":
						cancel()
					}
				}
				return v, nil
			})
			if calls != 2 || !errors.Is(err, tc.want) || tc.want == nil && string(body) != "signed" || tc.want != nil && body != nil {
				t.Fatalf("calls=%d bytes=%d error=%v", calls, len(body), err)
			}
		})
	}
}

func TestUploadRechecksBeforeDisclosingMismatch(t *testing.T) {
	var requests atomic.Int32
	files := attach(t, func(http.ResponseWriter, *http.Request) { requests.Add(1) })
	for _, body := range []string{"abc", "bad"} {
		var checked bool
		upload := fileflow.Upload(files, func(context.Context, string, string) (fileflow.Target, error) {
			return fileflow.Target{Key: "acts/a", Size: 3, SHA256: sha256.Sum256([]byte("abc")), AlreadyAccepted: true}, nil
		}, func(_ context.Context, actor, id string, seen fileflow.Observation) error {
			_, uploaded := seen.UploadedVersion()
			checked = actor == "owner" && id == "a" && !uploaded && seen.ContentMatches() == (body == "abc")
			return errors.New("hidden")
		}, func(_ context.Context, w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusNotFound) })
		mux := http.NewServeMux()
		mux.HandleFunc("PUT /acts/{id}", func(w http.ResponseWriter, r *http.Request) { upload(w, r, "owner", r.PathValue("id")) })
		req := httptest.NewRequest(http.MethodPut, "/acts/a", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/octet-stream")
		reply := httptest.NewRecorder()
		mux.ServeHTTP(reply, req)
		if !checked || reply.Code != 404 || requests.Load() != 0 {
			t.Fatal("replay or mismatch bypassed final access check")
		}
	}
}
