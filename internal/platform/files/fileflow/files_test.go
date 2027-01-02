package fileflow_test

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/files/fileflow"
	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
	"example.com/backend/internal/platform/service/configerr"
)

func TestUploadLimits(t *testing.T) {
	for _, tc := range []struct {
		name              string
		put, read         int64
		maxBytes, timeout int64
		minRequest        time.Duration
		valid             bool
	}{
		{"zero put", 0, 8, 4, 2000, 0, false},
		{"read below put", 4, 3, 4, 2000, 0, false},
		{"put above max", 4, 8, 3, 2000, 0, false},
		{"timeout equals full reserve", 4, 8, 4, 1400, 0, false},
		{"timeout above full reserve", 4, 8, 4, 1401, 0, true},
		{"read equals put", 4, 4, 4, 1401, 0, true},
		{"timeout equals minimum request", 4, 8, 4, 2000, 2 * time.Second, false},
		{"timeout above minimum request", 4, 8, 4, 2001, 2 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := service.Server{MaxBytes: tc.maxBytes, TimeoutMillis: tc.timeout}
			write := budget.DefaultWrite()
			write.MinimumRequest = tc.minRequest
			limits := fileflow.Limits{PutBytes: tc.put, ReadBytes: tc.read}
			if err := limits.Validate(server, write); (err == nil) != tc.valid {
				t.Fatalf("%+v: %v", tc, err)
			}
		})
	}
}

func attach(t *testing.T, write budget.Write, handler http.HandlerFunc) *fileflow.Files {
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
		files, err = fileflow.Attach(scope, cfg, service.Server{MaxBytes: 4, TimeoutMillis: 2500}, write, fileflow.Limits{PutBytes: 4, ReadBytes: 8})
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

func TestDownload(t *testing.T) {
	files := attach(t, budget.DefaultWrite(), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>"))
	})
	obj := s3store.Object{Key: "acts/1", Size: 6, SHA256: sha256.Sum256([]byte("<html>"))}
	for _, tc := range []struct {
		method string
		revoke bool
		body   string
	}{{"GET", false, "<html>"}, {"HEAD", false, ""}, {"GET", true, ""}} {
		calls := 0
		mux := http.NewServeMux()
		mux.HandleFunc("GET /file", func(w http.ResponseWriter, r *http.Request) {
			files.Download(w, r, func(context.Context) (s3store.Object, error) {
				calls++
				if tc.revoke && calls == 2 {
					return obj, errors.New("hidden")
				}
				return obj, nil
			}, func(_ context.Context, w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusNotFound) })
		})
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(tc.method, "/file", http.NoBody))
		if calls != 2 || w.Body.String() != tc.body {
			t.Fatalf("%+v: calls=%d body=%q", tc, calls, w.Body)
		}
		h := w.Result().Header
		if tc.revoke {
			if w.Code != 404 || h.Get("Content-Disposition") != "" || h.Get("Content-Length") != "" {
				t.Fatal("published file headers after revocation")
			}
		} else if w.Code != 200 || h.Get("Content-Type") != "application/octet-stream" || h.Get("Content-Length") != "6" ||
			h.Get("Content-Disposition") != `attachment; filename="attachment.bin"` ||
			h.Get("Cache-Control") != "no-store" || h.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("unsafe download: %d %v", w.Code, h)
		}
	}

	w := httptest.NewRecorder()
	files.Download(w, httptest.NewRequest(http.MethodGet, "/file", http.NoBody), func(context.Context) (s3store.Object, error) {
		return obj, nil
	}, nil)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("nil problem handler: %d", w.Code)
	}

	var gotErr error
	w = httptest.NewRecorder()
	var unattached *fileflow.Files
	unattached.Download(w, httptest.NewRequest(http.MethodGet, "/file", http.NoBody), func(context.Context) (s3store.Object, error) {
		return obj, nil
	}, func(_ context.Context, w http.ResponseWriter, err error) {
		gotErr = err
		w.WriteHeader(http.StatusInternalServerError)
	})
	if !errors.Is(gotErr, configerr.ErrAssembly) || w.Code != http.StatusInternalServerError {
		t.Fatalf("nil files: err=%v code=%d", gotErr, w.Code)
	}
}

func TestReadAfterAccessChange(t *testing.T) {
	files := attach(t, budget.DefaultWrite(), func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("signed"))
	})
	denied := errors.New("access revoked")
	original := s3store.Object{Key: "acts/1", Size: 6, SHA256: sha256.Sum256([]byte("signed"))}
	for _, tc := range []struct {
		name string
		want error
	}{
		{"ok", nil}, {"denied", denied}, {"key", fileflow.ErrBindingChanged}, {"size", fileflow.ErrBindingChanged}, {"checksum", fileflow.ErrBindingChanged}, {"cancelled", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			body, err := files.ReadAuthorized(ctx, func(context.Context) (s3store.Object, error) {
				calls++
				v := original
				if calls == 2 {
					switch tc.name {
					case "denied":
						return v, denied
					case "key":
						v.Key = "acts/2"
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

func TestUploadValidation(t *testing.T) {
	files := attach(t, budget.DefaultWrite(), func(http.ResponseWriter, *http.Request) {
		t.Error("invalid upload reached storage")
	})
	obj := s3store.Object{Key: "acts/key-canary", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
	loadOK := func(context.Context, string, string) (fileflow.Target, error) {
		return fileflow.Target{Object: obj}, nil
	}
	finalizeOK := func(context.Context, string, string, fileflow.Observation) error { return nil }
	problemOK := func(_ context.Context, w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusBadGateway) }
	reject := func(h fileflow.Handler[string], err error) {
		t.Helper()
		if h != nil || !errors.Is(err, configerr.ErrAssembly) {
			t.Fatalf("incomplete upload: handler=%t err=%v", h != nil, err)
		}
	}
	reject(fileflow.Upload(nil, loadOK, finalizeOK, problemOK))
	reject(fileflow.Upload(&fileflow.Files{}, loadOK, finalizeOK, problemOK))
	reject(fileflow.Upload[string](files, nil, finalizeOK, problemOK))
	reject(fileflow.Upload(files, loadOK, nil, problemOK))
	reject(fileflow.Upload(files, loadOK, finalizeOK, nil))
	for name, invalid := range map[string]fileflow.Target{
		"missing key":   {Object: s3store.Object{Size: 3, SHA256: obj.SHA256}},
		"empty file":    {Object: s3store.Object{Key: "acts/empty", SHA256: sha256.Sum256(nil)}},
		"negative size": {Object: s3store.Object{Key: "acts/negative", Size: -1, SHA256: obj.SHA256}},
		"invalid replay key": {
			Object:          s3store.Object{Key: "acts/../key", Size: 3, SHA256: obj.SHA256},
			AlreadyAccepted: true,
		},
	} {
		var gotErr error
		upload, err := fileflow.Upload(files, func(context.Context, string, string) (fileflow.Target, error) {
			return invalid, nil
		}, func(context.Context, string, string, fileflow.Observation) error {
			t.Errorf("%s: finalized invalid target", name)
			return nil
		}, func(_ context.Context, w http.ResponseWriter, err error) {
			gotErr = err
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPut, "/", strings.NewReader("abc"))
		req.Header.Set("Content-Type", "application/octet-stream")
		w := httptest.NewRecorder()
		upload(w, req, "owner", "a")
		if !errors.Is(gotErr, fileflow.ErrStorage) || !errors.Is(gotErr, s3store.ErrInvalid) || w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s: err=%v code=%d", name, gotErr, w.Code)
		}
	}
}

func TestUploadDecision(t *testing.T) {
	if bind, err := (fileflow.Observation{}).ShouldBind(fileflow.Target{}); bind || !errors.Is(err, fileflow.ErrBindingChanged) {
		t.Fatalf("zero observation: bind=%v err=%v", bind, err)
	}
	var puts atomic.Int32
	files := attach(t, budget.DefaultWrite(), func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Errorf("unexpected storage method %s", r.Method)
		}
		puts.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	obj := s3store.Object{Key: "acts/key-canary", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
	pending := fileflow.Target{Object: obj}
	accepted := fileflow.Target{Object: obj, AlreadyAccepted: true}
	otherKey, otherSize, otherDigest := accepted, pending, accepted
	otherKey.Key = "acts/other"
	otherSize.Size++
	otherDigest.SHA256[0]++
	for _, tc := range []struct {
		name            string
		target, current fileflow.Target
		body            string
		puts            int32
		bind            bool
		code            int
	}{
		{"fresh", pending, pending, "abc", 1, true, 204},
		{"concurrent", pending, accepted, "abc", 1, false, 204},
		{"replay", accepted, accepted, "abc", 0, false, 204},
		{"lost acceptance", accepted, pending, "abc", 0, false, 409},
		{"changed key", accepted, otherKey, "abc", 0, false, 409},
		{"changed size", pending, otherSize, "abc", 1, false, 409},
		{"changed digest", pending, otherDigest, "abc", 1, false, 409},
		{"wrong digest", pending, pending, "xyz", 0, false, 422},
		{"wrong length", otherSize, otherSize, "abc", 0, false, 422},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := puts.Load()
			var checked, bind bool
			upload, err := fileflow.Upload(files, func(context.Context, string, string) (fileflow.Target, error) {
				return tc.target, nil
			}, func(_ context.Context, _, _ string, seen fileflow.Observation) error {
				var log strings.Builder
				slog.New(slog.NewJSONHandler(&log, nil)).Info("upload", "target", tc.target, "seen", seen)
				if strings.Contains(fmt.Sprintf("%+v %#v %s", tc.target, seen, log.String()), "key-canary") {
					t.Fatal("object key in diagnostics")
				}
				if !strings.Contains(log.String(), `"target":"[redacted]"`) || !strings.Contains(log.String(), `"seen":"[redacted]"`) {
					t.Fatalf("missing redaction marker in log: %s", log.String())
				}
				checked = true
				var err error
				bind, err = seen.ShouldBind(tc.current)
				return err
			}, func(_ context.Context, w http.ResponseWriter, err error) {
				switch {
				case errors.Is(err, fileflow.ErrBindingChanged):
					w.WriteHeader(http.StatusConflict)
				case errors.Is(err, fileflow.ErrContentMismatch):
					w.WriteHeader(http.StatusUnprocessableEntity)
				default:
					t.Fatal(err)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPut, "/", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/octet-stream")
			w := httptest.NewRecorder()
			upload(w, req, "owner", "a")
			if got := puts.Load() - before; got != tc.puts || !checked || bind != tc.bind || w.Code != tc.code {
				t.Fatalf("puts=%d checked=%v bind=%v status=%d", got, checked, bind, w.Code)
			}
		})
	}
}

func TestUploadReservesFinalWrite(t *testing.T) {
	t.Run("write and reply", func(t *testing.T) {
		checkUploadReserve(t, budget.DefaultWrite(), 1400*time.Millisecond)
	})
	t.Run("minimum request", func(t *testing.T) {
		write := budget.DefaultWrite()
		write.MinimumRequest = 2 * time.Second
		checkUploadReserve(t, write, 2*time.Second)
	})
}

func checkUploadReserve(t *testing.T, write budget.Write, reserve time.Duration) {
	t.Helper()
	var requests atomic.Int32
	files := attach(t, write, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	obj := s3store.Object{Key: "acts/a", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
	var finalized atomic.Int32
	upload, err := fileflow.Upload(files, func(context.Context, string, string) (fileflow.Target, error) {
		return fileflow.Target{Object: obj}, nil
	}, func(context.Context, string, string, fileflow.Observation) error {
		finalized.Add(1)
		return nil
	}, func(ctx context.Context, w http.ResponseWriter, err error) {
		if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("want expired storage budget and live caller, got %v %v", err, ctx.Err())
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), reserve)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPut, "/", strings.NewReader("abc"))
	req.Header.Set("Content-Type", "application/octet-stream")
	w := httptest.NewRecorder()
	upload(w, req, "owner", "a")
	if requests.Load() != 0 || finalized.Load() != 0 || w.Code != http.StatusGatewayTimeout {
		t.Fatalf("short budget: requests=%d finalized=%d status=%d", requests.Load(), finalized.Load(), w.Code)
	}

	okCtx, okCancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
	defer okCancel()
	req = httptest.NewRequestWithContext(okCtx, http.MethodPut, "/", strings.NewReader("abc"))
	req.Header.Set("Content-Type", "application/octet-stream")
	w = httptest.NewRecorder()
	upload(w, req, "owner", "a")
	if requests.Load() != 1 || finalized.Load() != 1 || w.Code != http.StatusNoContent {
		t.Fatalf("sufficient budget: requests=%d finalized=%d status=%d", requests.Load(), finalized.Load(), w.Code)
	}
}

func TestUploadRechecksBeforeDisclosingMismatch(t *testing.T) {
	var requests atomic.Int32
	files := attach(t, budget.DefaultWrite(), func(http.ResponseWriter, *http.Request) { requests.Add(1) })
	for _, body := range []string{"abc", "bad"} {
		var checked bool
		upload, err := fileflow.Upload(files, func(context.Context, string, string) (fileflow.Target, error) {
			obj := s3store.Object{Key: "acts/a", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
			return fileflow.Target{Object: obj, AlreadyAccepted: true}, nil
		}, func(_ context.Context, actor, id string, seen fileflow.Observation) error {
			checked = actor == "owner" && id == "a"
			return errors.New("hidden")
		}, func(_ context.Context, w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusNotFound) })
		if err != nil {
			t.Fatal(err)
		}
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
