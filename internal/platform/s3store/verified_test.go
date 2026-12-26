package s3store_test

import (
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/s3store"
)

func reference() s3store.ObjectVersion {
	return s3store.ObjectVersion{Key: "files/keyCanary", VersionID: "versionCanary+/=", Size: 3, SHA256: sha256.Sum256([]byte("abc"))}
}

func TestValidVersionID(t *testing.T) {
	if !s3store.ValidVersionID("opaque+/=") || !s3store.ValidVersionID(strings.Repeat("é", 512)) {
		t.Fatal("valid version ID rejected")
	}
	for _, id := range []string{"", "null", " v", "v ", "v\x00", "\xff", strings.Repeat("é", 513)} {
		if s3store.ValidVersionID(id) {
			t.Error("invalid version ID accepted")
		}
	}
}

func TestPutAndRead(t *testing.T) {
	want := reference()
	var puts, gets atomic.Int32
	cfg := config(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/private-bucket/"+want.Key || !strings.Contains(r.Header.Get("Authorization"), "Credential=accessCanary/") ||
			!strings.Contains(r.Header.Get("Authorization"), "/us-east-1/s3/") {
			t.Error("wrong path, credentials or signing region")
		}
		w.Header().Set("X-Amz-Version-Id", want.VersionID)
		switch r.Method {
		case http.MethodPut:
			puts.Add(1)
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "abc" || r.ContentLength != 3 || r.Header.Get("X-Amz-Checksum-Sha256") != "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=" {
				t.Error("wrong PUT content, length or SHA-256")
			}
		case http.MethodGet:
			gets.Add(1)
			if r.URL.Query().Get("versionId") != want.VersionID {
				t.Error("GET did not select the specified version")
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
	input := []byte("abc")
	got, err := store.PutVerified(t.Context(), want.Key, input)
	clear(input)
	if err != nil || got != want || puts.Load() != 1 || gets.Load() != 1 {
		t.Fatalf("want one PUT and exact verified version: %v", err)
	}
	body, err := store.ReadVerified(t.Context(), got, got.Size)
	if err != nil || string(body) != "abc" || gets.Load() != 2 {
		t.Fatalf("want complete content: %v", err)
	}
}

func TestRejectInvalidReferenceBeforeNetwork(t *testing.T) {
	var calls atomic.Int32
	store := openStore(t, config(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	for _, tc := range []struct {
		key, version string
		size, limit  int64
	}{
		{"", "v", 1, 1}, {"a/../b", "v", 1, 1}, {"k", "", 1, 1}, {"k", "null", 1, 1}, {"k", "v", -1, 1}, {"k", "v", 2, 1}, {"k", "v", math.MaxInt64, math.MaxInt64},
	} {
		obj := s3store.ObjectVersion{Key: tc.key, VersionID: tc.version, Size: tc.size}
		if body, err := store.ReadVerified(t.Context(), obj, tc.limit); body != nil || !errors.Is(err, s3store.ErrInvalid) {
			t.Errorf("invalid reference not rejected: %v", err)
		}
	}
	if obj, err := store.PutVerified(t.Context(), "", nil); obj != (s3store.ObjectVersion{}) || !errors.Is(err, s3store.ErrInvalid) || calls.Load() != 0 {
		t.Fatal("invalid input reached storage or returned a version")
	}
}

func TestPutRequiresVersion(t *testing.T) {
	for _, id := range []string{"", "null"} {
		var calls atomic.Int32
		store := openStore(t, config(t, func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.Header().Set("X-Amz-Version-Id", id)
		}))
		if obj, err := store.PutVerified(t.Context(), "key", []byte("abc")); obj != (s3store.ObjectVersion{}) || !errors.Is(err, s3store.ErrIntegrity) || calls.Load() != 1 {
			t.Errorf("unversioned PUT %q published or attempted readback: %v", id, err)
		}
	}
}

func TestReadbackFailures(t *testing.T) {
	want := reference()
	for _, tc := range []struct {
		name, version, length, body string
	}{
		{"wrong version", "later", "3", "abc"},
		{"empty version", "", "3", "abc"},
		{"null version", "null", "3", "abc"},
		{"false length", want.VersionID, "4", "abc"},
		{"truncated", want.VersionID, "3", "ab"},
		{"extra byte", want.VersionID, "", "abcd"},
		{"wrong hash", want.VersionID, "3", "xyz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets atomic.Int32
			store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPut {
					w.Header().Set("X-Amz-Version-Id", want.VersionID)
					return
				}
				gets.Add(1)
				if r.URL.Query().Get("versionId") != want.VersionID {
					t.Error("GET fell back to latest")
				}
				w.Header().Set("X-Amz-Version-Id", tc.version)
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				if err := http.NewResponseController(w).Flush(); err != nil {
					t.Error(err)
				}
				_, _ = io.WriteString(w, tc.body)
			}))
			if obj, err := store.PutVerified(t.Context(), want.Key, []byte("abc")); obj != (s3store.ObjectVersion{}) || err == nil {
				t.Fatal("published despite readback failure")
			}
			if body, err := store.ReadVerified(t.Context(), want, 10); body != nil || err == nil || gets.Load() != 2 {
				t.Fatal("returned bytes or retried invalid GET")
			}
		})
	}
}

func TestBoundedReadReleasesConnection(t *testing.T) {
	obj := reference()
	released := make(chan struct{})
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Amz-Version-Id", obj.VersionID)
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
