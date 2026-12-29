package web_test

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestReadWithQuery(t *testing.T) {
	for _, target := range []string{"/?", "/?&", "/?after=%zz", "/?after=", "/?after=1&after=2", "/?after=2&extra=1", "/?other=1", "/?after=2&bad=%zz"} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, target, http.NoBody)
		if web.RequireQuery(w, r, "after") {
			t.Fatalf("accepted %q", target)
		}
		checkProblem(t, w, 400, "invalid_request")
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/?after=2", http.NoBody)
	r.Header.Set("Idempotency-Key", "00000000-0000-4000-8000-000000000001")
	if web.RequireQuery(w, r, "after") {
		t.Fatal("accepted idempotency key on query read")
	}
	checkProblem(t, w, 400, "invalid_request")
	w = httptest.NewRecorder()
	r = httptest.NewRequest(http.MethodGet, "/?after=2", strings.NewReader("{}"))
	if web.RequireQuery(w, r, "after") {
		t.Fatal("accepted body on query read")
	}
	checkProblem(t, w, 400, "invalid_request")
	for _, target := range []string{"/", "/?after=2", "/?status=open&after=1"} {
		if !web.RequireQuery(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, target, http.NoBody), "after", "status") {
			t.Fatalf("rejected %q", target)
		}
	}
}

func TestPathOnlyRead(t *testing.T) {
	if !web.RequirePathOnly(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/items", http.NoBody)) {
		t.Fatal("rejected a plain path")
	}
	for _, target := range []string{"/items?", "/items?after=2"} {
		w := httptest.NewRecorder()
		if web.RequirePathOnly(w, httptest.NewRequest(http.MethodGet, target, http.NoBody)) {
			t.Fatalf("accepted query on path-only read %q", target)
		}
		checkProblem(t, w, 400, "invalid_request")
	}
}

func TestReadBinaryHTTP1(t *testing.T) {
	const payload = "\x00\xff"
	server := testTransport(t, config(), mounted(t, nil, func(mux *http.ServeMux) {
		mux.HandleFunc("PUT /{$}", func(w http.ResponseWriter, r *http.Request) {
			body, ok := web.ReadBinary(w, r, 2)
			if !ok {
				if body != nil {
					t.Error("rejected body was published")
				}
				return
			}
			if string(body) != payload {
				t.Error("binary body changed")
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}))
	server.Start()
	const start = "PUT / HTTP/1.1\r\nHost: local\r\nContent-Type: application/octet-stream\r\n"
	const chunked = "PUT / HTTP/1.1\r\nHost: local\r\nContent-Type: Application/Octet-Stream\r\nTransfer-Encoding: chunked\r\n\r\n"
	conn := connect(t, server)
	defer conn.Close()
	reader := bufio.NewReader(conn)
	send(t, conn, start+"Content-Length: 2\r\n\r\n"+payload)
	checkReply(t, reader, 204, "")
	send(t, conn, chunked+"2\r\n"+payload+"\r\n0\r\n\r\n")
	checkReply(t, reader, 204, "")
	send(t, conn, "GET /livez HTTP/1.1\r\nHost: local\r\n\r\n")
	checkReply(t, reader, 200, "")

	for _, raw := range []string{
		start + "Content-Length: 3\r\n\r\n",
		chunked + "3\r\nabc\r\n0\r\n\r\n",
	} {
		checkResponses(t, server, raw, wantReply{413, "too_large"})
	}
	for _, extra := range []string{"Content-Encoding: gzip", "Content-Encoding:", "Content-Type: application/octet-stream"} {
		checkResponses(t, server, start+extra+"\r\nContent-Length: 2\r\n\r\n", wantReply{415, "unsupported_media_type"})
	}
	for _, value := range []string{"application/json", "application/octet-stream; charset=utf-8", "application/octet-\u017ftream"} {
		raw := "PUT / HTTP/1.1\r\nHost: local\r\nContent-Type: " + value + "\r\nContent-Length: 2\r\n\r\n" + payload
		checkResponses(t, server, raw, wantReply{415, "unsupported_media_type"})
	}
}
