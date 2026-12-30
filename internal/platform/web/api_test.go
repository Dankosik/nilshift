package web_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

func TestAPIHandlerRequiresHandler(t *testing.T) {
	for _, missing := range []http.Handler{nil, http.HandlerFunc(nil)} {
		if h, err := web.APIHandler(missing); h != nil || !errors.Is(err, configerr.ErrAssembly) {
			t.Errorf("%T: got %T, %v, want assembly failure", missing, h, err)
		}
	}
}

func TestAPIHandlerPanic(t *testing.T) {
	logs := oteltest.CaptureLogs(t)
	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/abort":
			if err := r.ParseMultipartForm(1); err != nil {
				t.Error(err)
			}
			panic(http.ErrAbortHandler)
		case "/before":
			w.Header().Set("Location", "/private-marker")
			w.Header().Set("Idempotency-Replayed", "true")
		case "/after":
			w.WriteHeader(http.StatusAccepted)
			if _, err := io.WriteString(w, "partial"); err != nil {
				t.Error(err)
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
			}
		}
		panic("private-marker")
	}))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTestServer(t, api)
	server.Start()
	t.Run("before", func(t *testing.T) {
		reply := getHTTP(t, server, "/before")
		checkProblemParts(t, reply.status, reply.header, reply.body, 500, "internal")
		if reply.header.Get("Cache-Control") != "no-store" || reply.header.Get("Location") != "" || reply.header.Get("Idempotency-Replayed") != "" {
			t.Errorf("unsafe failure headers: %v", reply.header)
		}
	})
	t.Run("after", func(t *testing.T) {
		conn := connect(t, server)
		defer conn.Close()
		send(t, conn, "GET /after HTTP/1.1\r\nHost: local\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusAccepted || string(body) != "partial" || !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("got %d %q %v, want truncated 202", resp.StatusCode, body, err)
		}
	})
	t.Run("abort", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("TMPDIR", dir)
		t.Setenv("TEMP", dir)
		conn := connect(t, server)
		defer conn.Close()
		send(t, conn, fmt.Sprintf("POST /abort HTTP/1.1\r\nHost: local\r\nContent-Type: multipart/form-data; boundary=part\r\nContent-Length: %d\r\n\r\n%s", len(multipartUpload), multipartUpload))
		if _, err := bufio.NewReader(conn).ReadByte(); !errors.Is(err, io.EOF) {
			t.Errorf("explicit abort did not close without response: %v", err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Errorf("multipart files after abort: %v, %v", files, err)
		}
	})
	if got := logs.String(); strings.Count(got, `"panic":true`) != 2 || strings.Contains(got, "private-marker") {
		t.Error("expected two redacted panic events")
	}
}

func TestAPIHandlerCancellation(t *testing.T) {
	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/child":
			child, cancel := context.WithCancel(r.Context())
			cancel()
			if r.Context().Err() != nil {
				t.Error("parent canceled")
			}
			if child.Err() != nil {
				web.RequestCanceled(w)
			}
		case "/committed":
			web.OutcomeUnknown(w)
			web.RequestCanceled(w)
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/child" {
			ctx, cancel := context.WithCancel(r.Context())
			cancel()
			r = r.WithContext(ctx)
		}
		api.ServeHTTP(w, r)
	}))
	server.Start()
	for _, path := range []string{"/parent", "/child", "/committed"} {
		t.Run(path[1:], func(t *testing.T) {
			reply := getHTTP(t, server, path)
			if path == "/committed" {
				checkProblemParts(t, reply.status, reply.header, reply.body, 500, "outcome_unknown")
			} else {
				checkProblemParts(t, reply.status, reply.header, reply.body, 499, "request_canceled")
			}
		})
	}
}

func TestAPIHandlerProtectsWholeSurface(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /items", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := web.ReadJSONBody(w, r, 1024); ok {
			w.WriteHeader(http.StatusCreated)
		}
	})
	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer valid" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTestServer(t, api)
	server.Config.ReadTimeout = 1500 * time.Millisecond
	server.Start()
	const auth = " HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer valid\r\n"
	for _, tc := range []struct {
		request string
		want    wantReply
	}{
		{"GET /livez" + auth + "\r\n", wantReply{404, "not_found"}},
		{"GET /items" + auth + "\r\n", wantReply{405, "method_not_allowed"}},
		{"POST /items" + auth + "Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{}", wantReply{201, ""}},
		{"POST /items HTTP/1.1\r\nHost: local\r\nContent-Length: 2\r\n\r\n", wantReply{401, "unauthorized"}},
	} {
		t.Run(http.StatusText(tc.want.status), func(t *testing.T) {
			conn := connect(t, server)
			defer conn.Close()
			send(t, conn, tc.request)
			reader := bufio.NewReader(conn)
			resp, err := http.ReadResponse(reader, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.want.status || resp.Close != (tc.want.status == 401) {
				t.Fatalf("got status %d, close=%t, err=%v", resp.StatusCode, resp.Close, err)
			}
			if tc.want.status >= 400 {
				checkProblemParts(t, resp.StatusCode, resp.Header, body, tc.want.status, tc.want.code)
			}
			if got := resp.Header.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
				t.Errorf("status %d: Cache-Control = %q", tc.want.status, got)
			}
			switch tc.want.status {
			case http.StatusMethodNotAllowed:
				checkAllow(t, resp.Header, "POST")
			case http.StatusUnauthorized:
				if resp.Header.Get("WWW-Authenticate") != "Bearer" {
					t.Error("missing challenge")
				}
				if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
					t.Errorf("host kept the rejected upload open: %v", err)
				}
			}
		})
	}
}
