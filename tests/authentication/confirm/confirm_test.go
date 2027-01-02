package browserconfirm_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/authentication/confirm"
	"example.com/backend/tests/authentication/confirm/internal/handler"
	"example.com/backend/tests/authentication/confirm/internal/svc"
)

func TestConfirmRequiresTimeForWork(t *testing.T) {
	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, MaxBytes: 256, TimeoutMillis: 600}
	_, _, err := browserconfirm.New(c, browser.Config{}, nil, nil)
	if detail, ok := configerr.Details(err); !ok || detail.Field != "TimeoutMillis" || detail.Reason != string(configerr.Conflict) {
		t.Fatalf("confirmation without time to write: got %v", err)
	}
}

func TestConfirmFailsClosedWithoutSessionMiddleware(t *testing.T) {
	c := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, MaxBytes: 256, TimeoutMillis: 1000}
	mux := http.NewServeMux()
	if err := handler.Mount(mux, &svc.ServiceContext{MaxBytes: c.MaxBytes}); err != nil {
		t.Fatal(err)
	}
	server, err := web.New(web.LocalServer(c), mux)
	if err != nil {
		t.Fatal(err)
	}
	const payload = `{"value":5}`
	body := strings.NewReader(payload)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/confirm", body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Account-Id", "217485ff-fde7-47a5-b473-b9a91a1eb971")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if w.Code != http.StatusUnauthorized || body.Len() != len(payload) ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		json.Unmarshal(w.Body.Bytes(), &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Status != http.StatusUnauthorized || problem.Code != "unauthorized" || problem.Title == "" {
		t.Fatalf("status %d, read %d bytes, body %q without a verified account", w.Code, len(payload)-body.Len(), w.Body.String())
	}
}
