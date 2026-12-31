package pghttp_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web"
)

func TestCommandProblems(t *testing.T) {
	called := false
	custom := errors.New("custom domain error")
	problem := pghttp.Problems(func(w http.ResponseWriter, err error) {
		called = true
		if errors.Is(err, custom) {
			web.Problem(w, http.StatusConflict)
			return
		}
		web.Error(w, err)
	})
	w := httptest.NewRecorder()
	problem(t.Context(), w, nil)
	if called || w.Body.Len() != 0 {
		t.Fatalf("nil error invoked fallback (%v) or wrote %q", called, w.Body)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w = httptest.NewRecorder()
	problem(ctx, w, custom)
	if !called || w.Code != http.StatusConflict || w.Body.Len() == 0 {
		t.Fatalf("cancellation masked a domain error: fallback=%v HTTP %d %q", called, w.Code, w.Body)
	}
	for _, tc := range []struct {
		err          error
		status       int
		code         string
		wantFallback bool
	}{
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), 500, "outcome_unknown", false},
		{errors.Join(idempotency.ErrUnresolved, web.StatusError(403)), 500, "outcome_unknown", false},
		{errors.Join(idempotency.ErrUnresolved, command.ErrDenied), 500, "outcome_unknown", false},
		{errors.Join(postgres.ErrCommitUnknown, command.ErrEffectFailed), 500, "outcome_unknown", false},
		{errors.Join(command.ErrDenied, idempotency.ErrMismatch), 403, "forbidden", false},
		{errors.Join(command.ErrDenied, context.DeadlineExceeded), 403, "forbidden", false},
		{command.Required(command.ErrDenied), 403, "forbidden", false},
		{idempotency.ErrMismatch, 422, "idempotency_payload_mismatch", false},
		{idempotency.ErrInProgress, 409, "idempotency_in_progress", false},
		{httpcommand.ErrKey, 400, "invalid_request", false},
		{context.Canceled, 499, "request_canceled", false},
		{errors.Join(custom, context.Canceled), 409, "conflict", true},
		{context.DeadlineExceeded, 504, "timeout", false},
		{command.Required(context.DeadlineExceeded), 504, "timeout", false},
		{command.Required(custom), 503, "dependency_unavailable", false},
		{postgres.ErrCommitAborted, 503, "dependency_unavailable", false},
		{custom, 409, "conflict", true},
		{web.StatusError(403), 403, "forbidden", true},
	} {
		called = false
		w := httptest.NewRecorder()
		problem(t.Context(), w, tc.err)
		var got struct {
			Code string `json:"code"`
		}
		if called != tc.wantFallback || w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Code != tc.code {
			t.Errorf("%v: fallback=%v HTTP %d %s", tc.err, called, w.Code, w.Body)
		}
	}
	fallbackDefault := pghttp.Problems(nil)
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{web.StatusError(403), 403, "forbidden"},
		{custom, 500, "internal"},
	} {
		w := httptest.NewRecorder()
		fallbackDefault(t.Context(), w, tc.err)
		var got struct {
			Code string `json:"code"`
		}
		if w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Code != tc.code {
			t.Errorf("default fallback %v: HTTP %d %s", tc.err, w.Code, w.Body)
		}
	}
}

func TestCanceledCaller(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	if pghttp.Handle(ctx, w, nil) {
		t.Fatal("cancellation consumed a successful result")
	}
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{context.Canceled, 499, "request_canceled"},
		{httpcommand.ErrKey, 400, "invalid_request"},
		{command.Required(context.Canceled), 503, "dependency_unavailable"},
		{errors.Join(postgres.ErrCommitUnknown, context.Canceled), 500, "outcome_unknown"},
		{errors.Join(idempotency.ErrUnresolved, context.Canceled), 500, "outcome_unknown"},
	} {
		w := httptest.NewRecorder()
		var problem struct {
			Code string `json:"code"`
		}
		if !pghttp.Handle(ctx, w, tc.err) || w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Code != tc.code {
			t.Errorf("%v: HTTP %d %s", tc.err, w.Code, w.Body)
		}
	}
}

func TestDomainProblemResponse(t *testing.T) {
	mux := http.NewServeMux()
	mount := func(path string, fallback func(http.ResponseWriter, error)) {
		problem := pghttp.Problems(fallback)
		mux.HandleFunc("GET /"+path, func(w http.ResponseWriter, r *http.Request) {
			problem(r.Context(), w, errors.New("private-cause"))
		})
	}
	mount("silent", func(w http.ResponseWriter, _ error) {
		w.Header().Set("Idempotency-Replayed", "true")
	})
	mount("hints", func(w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusEarlyHints) })
	mount("conflict", func(w http.ResponseWriter, _ error) { web.VersionConflict(w) })
	mount("status", func(w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusServiceUnavailable) })
	mount("body", func(w http.ResponseWriter, _ error) { _, _ = io.WriteString(w, "started") })
	mount("flushed", func(w http.ResponseWriter, _ error) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewTestServer(t, mux)
	server.Start()
	for _, tc := range []struct {
		path   string
		status int
		code   string
		body   string
	}{
		{"silent", 500, "internal", ""},
		{"hints", 500, "internal", ""},
		{"conflict", 409, "version_conflict", ""},
		{"status", 503, "", ""},
		{"body", 200, "", "started"},
		{"flushed", 200, "", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			hints := 0
			trace := &httptrace.ClientTrace{Got1xxResponse: func(status int, _ textproto.MIMEHeader) error {
				if status == http.StatusEarlyHints {
					hints++
				}
				return nil
			}}
			ctx := httptrace.WithClientTrace(t.Context(), trace)
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/"+tc.path, http.NoBody)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.status || (hints == 1) != (tc.path == "hints") {
				t.Fatalf("hints=%d HTTP %d %q, err=%v", hints, resp.StatusCode, body, err)
			}
			if tc.code == "" {
				if string(body) != tc.body {
					t.Errorf("appended to a final response: %q", body)
				}
				return
			}
			checkProblem(t, resp.Header, body, tc.status, tc.code)
		})
	}
}

func checkProblem(t *testing.T, header http.Header, body []byte, status int, code string) {
	t.Helper()
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if header.Get("Content-Type") != "application/problem+json" || header.Get("Idempotency-Replayed") != "" ||
		json.Unmarshal(body, &problem) != nil || problem.Status != status || problem.Code != code || strings.Contains(string(body), "private-cause") {
		t.Errorf("want %d %s, got %v %q", status, code, header, body)
	}
}

func TestOuterRequestStillLive(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"child", context.Canceled, 499, "request_canceled"},
		{"key", httpcommand.ErrKey, 400, "invalid_request"},
		{"commit_unknown", errors.Join(postgres.ErrCommitUnknown, context.Canceled), 500, "outcome_unknown"},
		{"required", command.Required(context.Canceled), 503, "dependency_unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				child, cancel := context.WithCancel(r.Context())
				cancel()
				pghttp.Problems(nil)(child, w, tc.err)
				if r.Context().Err() != nil {
					t.Error("canceled the outer request")
				}
			})
			api, err := web.New(web.LocalServer(service.LocalConfig{
				Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 256, MaxConcurrent: 1,
			}), handler)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewTestServer(t, api)
			server.Start()
			resp, err := server.Client().Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.status {
				t.Fatalf("HTTP %d %q, err=%v", resp.StatusCode, body, err)
			}
			checkProblem(t, resp.Header, body, tc.status, tc.code)
		})
	}
}

type replyProbe struct {
	http.ResponseWriter
	status int
	writes int
	body   string
}

func (p *replyProbe) WriteHeader(status int) {
	p.status = status
	p.ResponseWriter.WriteHeader(status)
}

func (p *replyProbe) Write(body []byte) (int, error) {
	p.writes++
	p.body += string(body)
	return p.ResponseWriter.Write(body)
}

func TestCommandDisconnect(t *testing.T) {
	entered := make(chan struct{})
	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
			pghttp.Problems(nil)(r.Context(), w, r.Context().Err())
		case <-time.After(5 * time.Second):
			t.Error("request did not observe disconnect")
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	var probe replyProbe
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probe.ResponseWriter = w
		api.ServeHTTP(&probe, r)
	}))
	server.Start()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := io.WriteString(conn, "POST /reserve HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("command did not start")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	server.Close()
	if probe.writes != 1 || probe.status != 499 || !strings.Contains(probe.body, `"code":"request_canceled"`) {
		t.Fatalf("after disconnect: %d writes, HTTP %d %q", probe.writes, probe.status, probe.body)
	}
}
