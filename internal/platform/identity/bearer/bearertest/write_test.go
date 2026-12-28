package bearertest_test

import (
	"net/http"
	"testing"

	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/webtest"
)

func TestBodylessWrite(t *testing.T) {
	write := bearertest.Write{Method: "POST", Target: "/checkout"}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if web.NoBody(w, r) {
			w.WriteHeader(http.StatusCreated)
		}
	})
	lost, err := webtest.LoseReply(handler, write.Request(t.Context(), ""))
	if err != nil || lost.StatusCode != http.StatusCreated {
		t.Fatalf("bodyless write got %d, err = %v", lost.StatusCode, err)
	}
}
