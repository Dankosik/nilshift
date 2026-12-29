package httpscheck_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/internal/httpscheck"
)

func TestHTTPSUpload(t *testing.T) {
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.StartTLS()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := httpscheck.RoundTrip(server.Client().Transport, req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Request.GetBody != nil || req.GetBody == nil {
		t.Fatal("upload must disable transport replay without changing the caller's request")
	}
	plain := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("sent plaintext request")
	}))
	plain.Start()
	insecure, err := http.NewRequestWithContext(t.Context(), http.MethodGet, plain.URL, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := httpscheck.RoundTrip(plain.Client().Transport, insecure); err == nil {
		resp.Body.Close()
		t.Fatal("accepted plaintext URL")
	}
}
