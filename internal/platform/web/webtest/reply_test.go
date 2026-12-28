package webtest_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/web/webtest"
)

func TestLoseReply(t *testing.T) {
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.TLS != nil {
			t.Error("unexpected TLS on HTTP request")
		}
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Error("expected a loopback connection")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "order" || r.Header.Get("Idempotency-Key") != "key" {
			t.Error("request changed")
		}
		w.Header().Set("Location", "/orders/1")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "created")
		w.Header().Del("Location")
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	server.Client().Timeout = 5 * time.Second
	request := func() *http.Request {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/orders", strings.NewReader("order"))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Idempotency-Key", "key")
		return r
	}
	lost, err := webtest.LoseReply(mux, request())
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || lost.StatusCode != http.StatusCreated || lost.Header.Get("Location") != "/orders/1" || string(lost.Body) != "created" {
		t.Fatal("expected one completed creation before disconnect")
	}
	resp, err := server.Client().Do(request())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || calls.Load() != 2 || resp.StatusCode != http.StatusCreated || resp.Header.Get("Location") != "/orders/1" || string(body) != "created" {
		t.Fatal("expected the explicit retry to receive the response")
	}
}

func TestLoseHTTPSReply(t *testing.T) {
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "https://shop.test/orders", nil)
	lost, err := webtest.LoseReply(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || !r.TLS.HandshakeComplete || r.Host != "shop.test" {
			t.Error("expected TLS and original request host")
		}
		w.WriteHeader(http.StatusAccepted)
	}), req)
	if err != nil || lost.StatusCode != http.StatusAccepted {
		t.Fatalf("lost response = %d, err = %v", lost.StatusCode, err)
	}
}

func TestLoseReplyRequiresCompletion(t *testing.T) {
	request := func(ctx context.Context) *http.Request {
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, "/orders", strings.NewReader("order"))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	t.Run("unexpected_response", func(t *testing.T) {
		req := request(t.Context())
		req.Header.Set("Expect", "unsupported")
		_, err := webtest.LoseReply(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("rejected request reached handler")
		}), req)
		if err == nil || !strings.Contains(err.Error(), "HTTP 417") {
			t.Fatalf("expected the HTTP rejection status, got %v", err)
		}
	})
	t.Run("before_dispatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := webtest.LoseReply(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("canceled request reached handler")
		}), request(ctx))
		if !errors.Is(err, context.Canceled) {
			t.Fatal("expected cancellation before dispatch")
		}
	})
	t.Run("in_flight", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		_, err := webtest.LoseReply(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			defer close(done)
			cancel()
			<-r.Context().Done()
		}), request(ctx))
		if !errors.Is(err, context.Canceled) {
			t.Fatal("expected cancellation during dispatch")
		}
		select {
		case <-done:
		default:
			t.Fatal("handler still active")
		}
	})
	t.Run("panic", func(t *testing.T) {
		_, err := webtest.LoseReply(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			panic("private canary")
		}), request(t.Context()))
		if err == nil || strings.Contains(err.Error(), "private canary") {
			t.Fatal("expected a redacted failure despite the accepted status")
		}
	})
}
