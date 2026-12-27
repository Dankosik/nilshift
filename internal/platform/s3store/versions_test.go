package s3store_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/s3store"
)

func TestVersionPages(t *testing.T) {
	const entry = "<Version><Key>acts/a</Key><VersionId>2</VersionId></Version>"
	const next = "<NextKeyMarker>acts/a</NextKeyMarker><NextVersionIdMarker>2</NextVersionIdMarker>"
	const more = "<IsTruncated>true</IsTruncated>"
	const done = "<IsTruncated>false</IsTruncated>"
	pos := s3store.Version{Key: "acts/a", VersionID: "3"}
	for _, tc := range []struct {
		name, xml string
		valid     bool
	}{
		{"next version", entry + next + more, true},
		{"final", entry + done, true},
		{"final with matching marker", entry + next + done, true},
		{"empty", done, true},
		{"delete marker", strings.ReplaceAll(entry, "Version>", "DeleteMarker>") + more + next, true},
		{"missing truncation", entry, false},
		{"two entries", entry + entry + done, false},
		{"empty truncated", more, false},
		{"empty with marker", next + done, false},
		{"foreign prefix", strings.Replace(entry, "acts/", "other/", 1) + done, false},
		{"missing marker", entry + more, false},
		{"wrong continuation", entry + more + strings.Replace(next, "2", "1", 1), false},
		{"wrong final marker", entry + done + strings.Replace(next, "2", "1", 1), false},
		{"repeated pair", strings.Replace(entry, "2", "3", 1) + done, false},
		{"repeated delete marker", strings.ReplaceAll(strings.Replace(entry, "2", "3", 1), "Version>", "DeleteMarker>") + done, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if q.Get("prefix") != "acts/" || q.Get("max-keys") != "1" || q.Get("key-marker") != pos.Key || q.Get("version-id-marker") != pos.VersionID {
					t.Error("missing scan boundary")
				}
				_, _ = fmt.Fprint(w, "<ListVersionsResult>"+tc.xml+"</ListVersionsResult>")
			}))
			page, found, err := store.ListVersion(t.Context(), "acts/", pos)
			if !tc.valid {
				if found || !errors.Is(err, s3store.ErrIntegrity) {
					t.Fatalf("unusable page accepted: %v", err)
				}
				return
			}
			if err != nil || found != (tc.name != "empty") || page.More != strings.Contains(tc.xml, more) || page.DeleteMarker != (tc.name == "delete marker") || (tc.name != "empty" && page.Version.VersionID != "2") {
				t.Fatalf("bad page: %+v %v", page, err)
			}
		})
	}
}

func TestNullVersionMarkerCanContinueListing(t *testing.T) {
	var requests atomic.Int32
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch requests.Add(1) {
		case 1:
			if q.Has("key-marker") || q.Has("version-id-marker") {
				t.Error("initial list sent continuation markers")
			}
			_, _ = fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated>
 <Version><Key>acts/a</Key><VersionId>null</VersionId></Version>
 <NextKeyMarker>acts/a</NextKeyMarker><NextVersionIdMarker>null</NextVersionIdMarker></ListVersionsResult>`)
		case 2:
			if q.Get("key-marker") != "acts/a" || q.Get("version-id-marker") != "null" {
				t.Error("continuation lost the null version marker")
			}
			_, _ = fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`)
		default:
			t.Error("unexpected list request")
		}
	}))
	first, found, err := store.ListVersion(t.Context(), "acts/", s3store.Version{})
	if err != nil || !found || !first.More || first.Version.Valid() {
		t.Fatalf("expected a listing marker for an unusable object version: %v", err)
	}
	last, found, err := store.ListVersion(t.Context(), "acts/", first.Version)
	if err != nil || found || last.More || last.Version != (s3store.Version{}) {
		t.Fatalf("unexpected result after continuing the list: %v", err)
	}
}

func TestExactVersionOperations(t *testing.T) {
	var requests atomic.Int32
	store := openStore(t, config(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		id := r.URL.Query().Get("versionId")
		if r.URL.Path != "/private-bucket/acts/a" || id == "" {
			t.Error("wrong version target")
		}
		switch id {
		case "missing":
			w.WriteHeader(http.StatusNotFound)
		case "mismatch":
			w.Header().Set("X-Amz-Version-Id", "other")
		case "marker":
			w.Header().Set("X-Amz-Version-Id", id)
			w.Header().Set("X-Amz-Delete-Marker", "true")
		case "gone":
			panic(http.ErrAbortHandler)
		default:
			w.Header().Set("X-Amz-Version-Id", id)
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusNoContent)
			}
		}
	}))
	v := s3store.Version{Key: "acts/a"}
	for _, id := range []string{"", "null", "\t"} {
		v.VersionID = id
		if err := store.DeleteVersion(t.Context(), v); !errors.Is(err, s3store.ErrInvalid) {
			t.Fatal(err)
		}
		if _, err := store.HasVersion(t.Context(), v); !errors.Is(err, s3store.ErrInvalid) {
			t.Fatal(err)
		}
	}
	if _, found, err := store.ListVersion(t.Context(), "acts/", s3store.Version{Key: "acts/a"}); found || !errors.Is(err, s3store.ErrInvalid) || requests.Load() != 0 {
		t.Fatal("invalid target reached network")
	}
	for _, id := range []string{"missing", "mismatch", "marker", "v/2+3"} {
		v.VersionID = id
		ok, err := store.HasVersion(t.Context(), v)
		if err != nil || ok != (id == "v/2+3") {
			t.Fatalf("HEAD %q: %t %v", id, ok, err)
		}
	}
	if err := store.DeleteVersion(t.Context(), v); err != nil {
		t.Fatal(err)
	}
	v.VersionID = "gone"
	if err := store.DeleteVersion(t.Context(), v); !errors.Is(err, s3store.ErrUnavailable) || requests.Load() != 6 {
		t.Fatalf("failed deletion: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.DeleteVersion(ctx, v); !errors.Is(err, context.Canceled) || requests.Load() != 6 {
		t.Fatalf("pre-cancelled deletion: %v", err)
	}
}
