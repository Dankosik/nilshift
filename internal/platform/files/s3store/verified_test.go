package s3store_test

import (
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/files/s3store"
)

func reference() s3store.Object {
	return s3store.Object{Key: "files/keyCanary", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
}

func TestPutAndRead(t *testing.T) {
	want := reference()
	var puts, gets atomic.Int32
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/private-bucket/"+want.Key || !strings.Contains(r.Header.Get("Authorization"), "Credential=accessCanary/") ||
			!strings.Contains(r.Header.Get("Authorization"), "/us-east-1/s3/") {
			t.Error("wrong path, credentials or signing region")
		}
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if r.Header.Get("If-None-Match") != "*" || err != nil || string(body) != "abc" || r.ContentLength != 3 || r.Header.Get("X-Amz-Checksum-Sha256") != "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=" {
				t.Error("wrong PUT content, length or SHA-256")
			}
			if puts.Add(1) > 1 {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
			}
		case http.MethodGet:
			gets.Add(1)
			if r.URL.Query().Has("versionId") {
				t.Error("unexpected version")
			}
			_, _ = io.WriteString(w, "abc")
		default:
			t.Error("unexpected operation")
		}
	})
	t.Setenv("AWS_ENDPOINT_URL_S3", "https://invalid.invalid")
	t.Setenv("AWS_ACCESS_KEY_ID", "wrong")
	t.Setenv("AWS_REGION", "other")
	t.Setenv("HTTPS_PROXY", "https://invalid.invalid")
	store := openStore(t, cfg)
	if store.Client() == nil {
		t.Fatal("missing native S3 client")
	}
	input := []byte("abc")
	got, err := store.PutVerified(t.Context(), want.Key, input)
	clear(input)
	if err != nil || got != want || puts.Load() != 1 || gets.Load() != 0 {
		t.Fatalf("want one conditional PUT: %v", err)
	}
	body, err := store.ReadVerified(t.Context(), got, got.Size)
	if err != nil || string(body) != "abc" || gets.Load() != 1 {
		t.Fatalf("want complete content: %v", err)
	}
	replayed, err := store.PutVerified(t.Context(), want.Key, body)
	if err != nil || replayed != want || puts.Load() != 2 || gets.Load() != 2 {
		t.Fatalf("want one conditional PUT and one verification GET on replay: %v", err)
	}
}

func TestErrorBodyLimitDoesNotLimitObjects(t *testing.T) {
	data := strings.Repeat("a", 1<<20)
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut || r.Method == http.MethodDelete {
			_, _ = io.WriteString(w, strings.Repeat(" ", 1<<20))
			return
		}
		switch r.URL.Path {
		case "/private-bucket/large":
			_, _ = io.WriteString(w, data)
			return
		case "/private-bucket/choices":
			w.WriteHeader(http.StatusMultipleChoices)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
		if r.URL.Path != "/private-bucket/missing" {
			_, _ = io.WriteString(w, strings.Repeat(" ", 1<<20))
		}
		_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
	}))
	obj := s3store.Object{Key: "large", Size: 1 << 20, SHA256: sha256.Sum256([]byte(data))}
	if body, err := store.ReadVerified(t.Context(), obj, obj.Size); err != nil || string(body) != data {
		t.Fatalf("large object: %v", err)
	}
	if _, err := store.PutVerified(t.Context(), "key", []byte("abc")); !errors.Is(err, s3store.ErrUnavailable) {
		t.Errorf("oversized PUT response: %v", err)
	}
	if err := store.Delete(t.Context(), "key"); !errors.Is(err, s3store.ErrUnavailable) {
		t.Errorf("oversized DELETE response: %v", err)
	}
	for key, want := range map[string]error{
		"missing":   s3store.ErrNotFound,
		"oversized": s3store.ErrUnavailable,
		"choices":   s3store.ErrUnavailable,
	} {
		obj.Key = key
		if body, err := store.ReadVerified(t.Context(), obj, obj.Size); body != nil || !errors.Is(err, want) {
			t.Errorf("%s: got %v, want %v", key, err, want)
		}
	}
}

func TestRejectInvalidReferenceBeforeNetwork(t *testing.T) {
	var calls atomic.Int32
	store := openStore(t, config(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	for _, tc := range []struct {
		key         string
		size, limit int64
	}{
		{"", 1, 1}, {"a/../b", 1, 1}, {"k", -1, 1}, {"k", 2, 1}, {"k", 0, 0}, {"k", math.MaxInt64, math.MaxInt64},
	} {
		obj := s3store.Object{Key: tc.key, Size: tc.size}
		if body, err := store.ReadVerified(t.Context(), obj, tc.limit); body != nil || !errors.Is(err, s3store.ErrInvalid) {
			t.Errorf("invalid reference not rejected: %v", err)
		}
		if body, err := store.ReadVersionVerified(t.Context(), obj, "v1", tc.limit); body != nil || !errors.Is(err, s3store.ErrInvalid) {
			t.Errorf("invalid versioned reference not rejected: %v", err)
		}
	}
	for _, version := range []string{"", "null"} {
		if body, err := store.ReadVersionVerified(t.Context(), reference(), version, 3); body != nil || !errors.Is(err, s3store.ErrInvalid) {
			t.Errorf("invalid version %q not rejected: %v", version, err)
		}
	}
	for _, unopened := range []*s3store.Store{nil, {}} {
		if body, err := unopened.ReadVersionVerified(t.Context(), reference(), "v1", 3); body != nil || !errors.Is(err, s3store.ErrConfig) {
			t.Errorf("unopened store: %v", err)
		}
	}
	if obj, err := store.PutVerified(t.Context(), "", nil); obj != (s3store.Object{}) || !errors.Is(err, s3store.ErrInvalid) {
		t.Fatalf("invalid PUT key: %v", err)
	}
	if err := store.Delete(t.Context(), "."); !errors.Is(err, s3store.ErrInvalid) {
		t.Fatalf("invalid DELETE key: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid input reached storage")
	}
}

func TestReadVersionVerified(t *testing.T) {
	const version = "accepted+1/2="
	obj := reference()
	for _, tc := range []struct {
		name, version, body string
		wantErr             error
	}{
		{"accepted", version, "abc", nil},
		{"missing ID", "", "abc", s3store.ErrIntegrity},
		{"different ID", "later", "abc", s3store.ErrIntegrity},
		{"wrong length", version, "abcd", s3store.ErrIntegrity},
		{"wrong hash", version, "xyz", s3store.ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != http.MethodGet || r.URL.Path != "/private-bucket/"+obj.Key || r.URL.Query().Get("versionId") != version {
					t.Error("expected GET of exact version")
				}
				if tc.version != "" {
					w.Header().Set("X-Amz-Version-Id", tc.version)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			body, err := store.ReadVersionVerified(t.Context(), obj, version, 3)
			if !errors.Is(err, tc.wantErr) || calls.Load() != 1 {
				t.Fatalf("read: calls=%d err=%v, want one call and %v", calls.Load(), err, tc.wantErr)
			}
			if err != nil && body != nil || err == nil && string(body) != "abc" {
				t.Fatalf("unexpected result body %q", body)
			}
		})
	}
}

func TestReadEmptyObject(t *testing.T) {
	var calls atomic.Int32
	store := openStore(t, config(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	obj := s3store.Object{Key: "empty", SHA256: sha256.Sum256(nil)}
	if body, err := store.ReadVerified(t.Context(), obj, 0); body != nil || !errors.Is(err, s3store.ErrInvalid) || calls.Load() != 0 {
		t.Fatalf("zero limit: calls=%d err=%v", calls.Load(), err)
	}
	if body, err := store.ReadVerified(t.Context(), obj, 1); err != nil || len(body) != 0 || calls.Load() != 1 {
		t.Fatalf("empty object: calls=%d err=%v", calls.Load(), err)
	}
}

func TestRejectUnexpectedStorageResult(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		header string
		body   string
		want   error
	}{
		{"conflict", 409, "", "", s3store.ErrUnavailable},
		{"bad_digest", 400, "", "<Error><Code>BadDigest</Code></Error>", s3store.ErrIntegrity},
		{"versioning", 200, "X-Amz-Version-Id", "", s3store.ErrIntegrity},
		{"checksum", 200, "X-Amz-Checksum-Sha256", "", s3store.ErrIntegrity},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut {
					t.Error("unexpected read")
				}
				if test.header != "" {
					w.Header().Set(test.header, "unexpected")
				}
				w.WriteHeader(test.status)
				if test.body != "" {
					_, _ = io.WriteString(w, test.body)
				}
			}))
			if obj, err := store.PutVerified(t.Context(), "key", []byte("abc")); obj != (s3store.Object{}) || !errors.Is(err, test.want) {
				t.Fatalf("invalid result: %v", err)
			}
		})
	}
}

func TestDeleteDenied(t *testing.T) {
	store := openStore(t, config(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>secretCanary</Message></Error>")
	}))
	if err := store.Delete(t.Context(), reference().Key); !errors.Is(err, fs.ErrPermission) || strings.Contains(err.Error(), "secretCanary") {
		t.Fatal("expected redacted permission denial")
	}
}

func TestDeleteRejectsVersioning(t *testing.T) {
	for header, value := range map[string]string{
		"X-Amz-Version-Id":    "null",
		"X-Amz-Delete-Marker": "true",
	} {
		t.Run(header, func(t *testing.T) {
			store := openStore(t, config(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(header, value)
				w.WriteHeader(http.StatusNoContent)
			}))
			if err := store.Delete(t.Context(), reference().Key); !errors.Is(err, s3store.ErrIntegrity) {
				t.Fatalf("accepted versioned deletion: %v", err)
			}
		})
	}
}

func TestReadbackFailures(t *testing.T) {
	want := reference()
	for _, tc := range []struct {
		name, length, body string
		wantErr            error
	}{
		{"false length", "4", "abc", s3store.ErrIntegrity},
		{"truncated", "3", "ab", s3store.ErrUnavailable},
		{"extra byte", "", "abcd", s3store.ErrIntegrity},
		{"wrong hash", "3", "xyz", s3store.ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets atomic.Int32
			store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
					return
				}
				gets.Add(1)
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Error(err)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			if obj, err := store.PutVerified(t.Context(), want.Key, []byte("abc")); obj != (s3store.Object{}) || !errors.Is(err, tc.wantErr) {
				t.Fatalf("PutVerified = (%v, %v), want %v", obj, err, tc.wantErr)
			}
			if body, err := store.ReadVerified(t.Context(), want, 10); body != nil || !errors.Is(err, tc.wantErr) || gets.Load() != 2 {
				t.Fatalf("ReadVerified = (%q, %v) gets=%d, want %v", body, err, gets.Load(), tc.wantErr)
			}
		})
	}
}

func TestBoundedReadReleasesConnection(t *testing.T) {
	obj := reference()
	released := make(chan struct{})
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "abcd")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		select {
		case <-r.Context().Done():
			close(released)
		case <-time.After(5 * time.Second):
			t.Error("server still sending after rejection")
		}
	}))
	if body, err := store.ReadVerified(t.Context(), obj, 10); body != nil || !errors.Is(err, s3store.ErrIntegrity) {
		t.Fatalf("did not reject extra byte immediately: %v", err)
	}
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Error("request not released")
	}
}

func TestVersionedBucketCannotPassOnReplay(t *testing.T) {
	obj := reference()
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		w.Header().Set("X-Amz-Version-Id", "unexpected")
		_, _ = io.WriteString(w, "abc")
	}))
	if got, err := store.PutVerified(t.Context(), obj.Key, []byte("abc")); got != (s3store.Object{}) || !errors.Is(err, s3store.ErrIntegrity) {
		t.Errorf("accepted versioned replay: %v", err)
	}
	if got, err := store.ReadVerified(t.Context(), obj, 3); got != nil || !errors.Is(err, s3store.ErrIntegrity) {
		t.Errorf("accepted versioned download: %v", err)
	}
}
