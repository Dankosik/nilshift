package s3store_test

import (
	"context"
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

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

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
	t.Parallel()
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
		case "/private-bucket/empty":
			w.WriteHeader(http.StatusOK)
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
	emptyObj := s3store.Object{Key: "empty", SHA256: sha256.Sum256(nil)}
	if body, err := store.ReadVerified(t.Context(), emptyObj, 1); err != nil || len(body) != 0 {
		t.Fatalf("empty object: %v", err)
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
	t.Parallel()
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
	for _, version := range []string{"", "null", " v1", "v1\n", "v1\x00", strings.Repeat("v", 1025)} {
		if body, err := store.ReadVersionVerified(t.Context(), reference(), version, 3); body != nil || !errors.Is(err, s3store.ErrInvalid) {
			t.Errorf("invalid version %q not rejected: %v", version, err)
		}
	}
	if obj, err := store.PutVerified(t.Context(), "", nil); obj != (s3store.Object{}) || !errors.Is(err, s3store.ErrInvalid) {
		t.Fatalf("invalid PUT key: %v", err)
	}
	if err := store.Delete(t.Context(), "."); !errors.Is(err, s3store.ErrInvalid) || !strings.Contains(err.Error(), "s3 delete") {
		t.Fatalf("invalid DELETE key: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid input reached storage")
	}
}

func TestCanceledContextRejectedBeforeNetwork(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	store := openStore(t, config(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := store.PutVerified(canceled, "files/key", []byte("abc")); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "s3 put") {
		t.Errorf("canceled PutVerified = %v", err)
	}
	if _, err := store.ReadVerified(canceled, reference(), 10); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "s3 read") {
		t.Errorf("canceled ReadVerified = %v", err)
	}
	if _, err := store.ReadVersionVerified(canceled, reference(), "v1", 10); !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "s3 read") {
		t.Errorf("canceled ReadVersionVerified = %v", err)
	}
	if err := store.Delete(canceled, "files/key"); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "s3 delete") {
		t.Errorf("canceled Delete = %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("canceled operations reached storage: %d calls", calls.Load())
	}
}

func TestClassify(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	forbidden := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusForbidden}},
		Err:      errors.New("access denied"),
	}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want error
	}{
		{"nil", t.Context(), nil, nil},
		{"nil context with nil error", nil, nil, nil},
		{"nil context with not found", nil, &smithy.GenericAPIError{Code: "NoSuchKey"}, s3store.ErrNotFound},
		{"nil context with fallback", nil, errors.New("boom"), s3store.ErrUnavailable},
		{"nil with canceled context", canceled, nil, nil},
		{"canceled context", canceled, errors.New("other"), context.Canceled},
		{"deadline error", t.Context(), context.DeadlineExceeded, context.DeadlineExceeded},
		{"forbidden", t.Context(), forbidden, fs.ErrPermission},
		{"no such key", t.Context(), &smithy.GenericAPIError{Code: "NoSuchKey"}, s3store.ErrNotFound},
		{"no such version", t.Context(), &smithy.GenericAPIError{Code: "NoSuchVersion"}, s3store.ErrNotFound},
		{"bad digest", t.Context(), &smithy.GenericAPIError{Code: "BadDigest"}, s3store.ErrIntegrity},
		{"fallback", t.Context(), errors.New("boom"), s3store.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := s3store.Classify(tc.ctx, tc.err)
			if !errors.Is(got, tc.want) || (got != nil && got.Error() != tc.want.Error()) {
				t.Fatalf("Classify = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReadVersionVerified(t *testing.T) {
	t.Parallel()
	const version = "accepted+1/2="
	type versionCase struct {
		key, version, body string
		wantErr            error
	}
	cases := []versionCase{
		{"accepted", version, "abc", nil},
		{"missing_id", "", "abc", s3store.ErrIntegrity},
		{"different_id", "later", "abc", s3store.ErrIntegrity},
		{"wrong_length", version, "abcd", s3store.ErrIntegrity},
		{"wrong_hash", version, "xyz", s3store.ErrIntegrity},
	}
	byPath := make(map[string]versionCase, len(cases))
	for _, tc := range cases {
		byPath["/private-bucket/files/"+tc.key] = tc
	}
	var calls atomic.Int32
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		tc, ok := byPath[r.URL.Path]
		if !ok || r.Method != http.MethodGet || r.URL.Query().Get("versionId") != version {
			t.Errorf("unexpected GET %s?%s", r.URL.Path, r.URL.RawQuery)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if tc.version != "" {
			w.Header().Set("X-Amz-Version-Id", tc.version)
		}
		_, _ = io.WriteString(w, tc.body)
	}))
	for _, tc := range cases {
		obj := reference()
		obj.Key = "files/" + tc.key
		before := calls.Load()
		body, err := store.ReadVersionVerified(t.Context(), obj, version, 3)
		if !errors.Is(err, tc.wantErr) || calls.Load()-before != 1 {
			t.Fatalf("%s: calls=%d err=%v, want one call and %v", tc.key, calls.Load()-before, err, tc.wantErr)
		}
		if err != nil && body != nil || err == nil && string(body) != "abc" {
			t.Fatalf("%s: unexpected result body %q", tc.key, body)
		}
	}
}

func TestRejectUnexpectedStorageResult(t *testing.T) {
	t.Parallel()
	type putCase struct {
		name   string
		status int
		header string
		body   string
		want   error
	}
	cases := []putCase{
		{"conflict", 409, "", "", s3store.ErrUnavailable},
		{"bad_digest", 400, "", "<Error><Code>BadDigest</Code></Error>", s3store.ErrIntegrity},
		{"versioning", 200, "X-Amz-Version-Id", "", s3store.ErrIntegrity},
		{"checksum", 200, "X-Amz-Checksum-Sha256", "", s3store.ErrIntegrity},
	}
	byPath := make(map[string]putCase, len(cases))
	for _, tc := range cases {
		byPath["/private-bucket/"+tc.name] = tc
	}
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		tc, ok := byPath[r.URL.Path]
		if !ok || r.Method != http.MethodPut {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if tc.header != "" {
			w.Header().Set(tc.header, "unexpected")
		}
		w.WriteHeader(tc.status)
		if tc.body != "" {
			_, _ = io.WriteString(w, tc.body)
		}
	}))
	for _, tc := range cases {
		if obj, err := store.PutVerified(t.Context(), tc.name, []byte("abc")); obj != (s3store.Object{}) || !errors.Is(err, tc.want) {
			t.Fatalf("%s: invalid result: %v", tc.name, err)
		}
	}
}

func TestDeleteFailures(t *testing.T) {
	t.Parallel()
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/private-bucket/denied":
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>secretCanary</Message></Error>")
		case "/private-bucket/version_id":
			w.Header().Set("X-Amz-Version-Id", "null")
			w.WriteHeader(http.StatusNoContent)
		case "/private-bucket/delete_marker":
			w.Header().Set("X-Amz-Delete-Marker", "true")
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected DELETE %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	if err := store.Delete(t.Context(), "denied"); !errors.Is(err, fs.ErrPermission) || strings.Contains(err.Error(), "secretCanary") {
		t.Fatalf("expected redacted permission denial, got %v", err)
	}
	for _, key := range []string{"version_id", "delete_marker"} {
		if err := store.Delete(t.Context(), key); !errors.Is(err, s3store.ErrIntegrity) || !strings.Contains(err.Error(), "s3 delete") {
			t.Fatalf("%s: accepted versioned deletion: %v", key, err)
		}
	}
}

func TestReadbackFailures(t *testing.T) {
	t.Parallel()
	type readbackCase struct {
		key, length, version, body string
		wantErr                    error
	}
	cases := []readbackCase{
		{"false_length", "4", "", "abc", s3store.ErrIntegrity},
		{"truncated", "3", "", "ab", s3store.ErrUnavailable},
		{"extra_byte", "", "", "abcd", s3store.ErrIntegrity},
		{"wrong_hash", "3", "", "xyz", s3store.ErrIntegrity},
		{"versioned", "3", "unexpected", "abc", s3store.ErrIntegrity},
	}
	byPath := make(map[string]readbackCase, len(cases))
	for _, tc := range cases {
		byPath["/private-bucket/files/"+tc.key] = tc
	}
	var gets atomic.Int32
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		tc, ok := byPath[r.URL.Path]
		if !ok {
			t.Errorf("unexpected GET %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gets.Add(1)
		if tc.version != "" {
			w.Header().Set("X-Amz-Version-Id", tc.version)
		}
		if tc.length != "" {
			w.Header().Set("Content-Length", tc.length)
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		_, _ = io.WriteString(w, tc.body)
	}))
	for _, tc := range cases {
		want := reference()
		want.Key = "files/" + tc.key
		before := gets.Load()
		if obj, err := store.PutVerified(t.Context(), want.Key, []byte("abc")); obj != (s3store.Object{}) || !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s PutVerified = (%v, %v), want %v", tc.key, obj, err, tc.wantErr)
		}
		if body, err := store.ReadVerified(t.Context(), want, 10); body != nil || !errors.Is(err, tc.wantErr) || gets.Load()-before != 2 {
			t.Fatalf("%s ReadVerified = (%q, %v) gets=%d, want %v", tc.key, body, err, gets.Load()-before, tc.wantErr)
		}
	}
}

func TestBoundedReadReleasesConnection(t *testing.T) {
	t.Parallel()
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
