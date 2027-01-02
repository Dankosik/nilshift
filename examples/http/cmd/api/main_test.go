package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/service"
)

func TestShipping(t *testing.T) {
	mux := http.NewServeMux()
	cfg, err := service.Load[service.LocalConfig]("local.yaml")
	if err != nil {
		t.Fatal(err)
	}
	mount(mux, cfg)
	for _, tc := range []struct {
		body   string
		status int
		want   string
	}{
		{`{"grams":1}`, 200, `{"cents":500}`},
		{`{"grams":1000}`, 200, `{"cents":500}`},
		{`{"grams":1001}`, 200, `{"cents":600}`},
		{`{"grams":30000}`, 200, `{"cents":3400}`},
		{`{"grams":30001}`, 400, `"invalid_request"`},
		{`{"grams":0}`, 400, `"invalid_request"`},
		{`{"grams":10,"extra":1}`, 400, `"invalid_request"`},
		{`{"grams":1}` + strings.Repeat(" ", 4096), 413, `"too_large"`},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/shipping", strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.want) || (w.Code >= 400 && w.Header().Get("Content-Type") != "application/problem+json") {
			t.Fatalf("got %d %s, want %d %s", w.Code, w.Body, tc.status, tc.want)
		}
		t.Logf("%.32s -> %d %s", tc.body, w.Code, strings.TrimSpace(w.Body.String()))
	}
}
