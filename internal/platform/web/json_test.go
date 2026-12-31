package web_test

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/web"
)

func checkProblemParts(t *testing.T, gotStatus int, header http.Header, raw []byte, status int, code string) {
	t.Helper()
	var body struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true))
	if err != nil || header.Get("Content-Type") != "application/problem+json" ||
		gotStatus != status || body.Status != status || body.Code != code || body.Title == "" ||
		strings.Contains(string(raw), "private-marker") {
		t.Fatalf("want %d %s, got %d %s %s", status, code, gotStatus, header, raw)
	}
}

func checkProblem(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	checkProblemParts(t, w.Code, w.Header(), w.Body.Bytes(), status, code)
}

func TestProblem(t *testing.T) {
	for status, code := range map[int]string{
		400: "invalid_request", 401: "unauthorized", 403: "forbidden", 404: "not_found",
		405: "method_not_allowed", 408: "request_timeout", 409: "conflict", 413: "too_large",
		415: "unsupported_media_type", 422: "unprocessable_entity", 429: "rate_limited",
		500: "internal", 502: "invalid_reply",
		503: "unavailable", 504: "timeout",
	} {
		w := httptest.NewRecorder()
		web.Problem(w, status)
		if w.Result().Header.Get("Cache-Control") != "" {
			t.Fatal("ordinary problem unexpectedly overrides the application's cache policy")
		}
		checkProblem(t, w, status, code)
		cause := web.StatusError(status)
		for _, err := range []error{cause, fmt.Errorf("private-marker: %w", cause)} {
			w := httptest.NewRecorder()
			web.Error(w, err)
			checkProblem(t, w, status, code)
		}
	}
	for _, err := range []error{web.ErrInvalidCursor, fmt.Errorf("private-marker: %w", web.ErrInvalidCursor)} {
		w := httptest.NewRecorder()
		web.Error(w, err)
		checkProblem(t, w, 400, "invalid_cursor")
	}
	for _, err := range []error{errors.New("private-marker"), web.StatusError(http.StatusTeapot)} {
		w := httptest.NewRecorder()
		web.Error(w, err)
		checkProblem(t, w, 500, "internal")
	}
	w := httptest.NewRecorder()
	web.Problem(w, 999)
	checkProblem(t, w, 500, "internal")
	w = httptest.NewRecorder()
	web.OutcomeUnknown(w)
	checkProblem(t, w, 500, "outcome_unknown")
}

func TestErrorWith(t *testing.T) {
	for _, handle := range []func(http.ResponseWriter, error){nil, func(http.ResponseWriter, error) {}} {
		w := httptest.NewRecorder()
		web.ErrorWith(w, web.StatusError(http.StatusForbidden), handle)
		checkProblem(t, w, 403, "forbidden")
	}
	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		web.VersionConflict(w)
		web.ErrorWith(w, errors.New("private-marker"), func(w http.ResponseWriter, _ error) {
			_, _ = w.Write([]byte("already committed"))
		})
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", http.NoBody))
	checkProblem(t, w, 409, "version_conflict")
}

func TestProductProblem(t *testing.T) {
	for _, tc := range []struct {
		status      int
		code, title string
	}{
		{399, "invalid", "private-marker"},
		{600, "invalid", "private-marker"},
		{422, "", "private-marker"},
		{422, "invalid", ""},
		{422, "invalid", "truncated \xc3"},
		{422, "bad\xff", "private-marker"},
	} {
		w := httptest.NewRecorder()
		w.Header().Set("X-Private", "secret")
		web.WriteProblem(w, tc.status, tc.code, tc.title)
		checkProblem(t, w, 500, "internal")
		if w.Result().Header.Get("X-Private") != "" {
			t.Errorf("invalid problem retained pending headers for status %d", tc.status)
		}
	}
	w := httptest.NewRecorder()
	w.Header().Set("Location", "/stale")
	web.WriteProblem(w, 422, "invalid_seat", "Choose another seat")
	checkProblem(t, w, 422, "invalid_seat")
	if w.Result().Header.Get("Location") != "" || !strings.Contains(w.Body.String(), "Choose another seat") {
		t.Fatalf("unexpected product problem %v %s", w.Header(), w.Body)
	}
}

type input struct {
	Count *int    `json:"count"`
	Label *string `json:"label"`
}

func request(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestDecodeRequiresOneStrictObject(t *testing.T) {
	w := httptest.NewRecorder()
	if dst, ok := web.Decode[input](w, request("{}"), 0); ok || dst != (input{}) {
		t.Fatal("accepted missing body limit")
	}
	checkProblem(t, w, 500, "internal")
	w = httptest.NewRecorder()
	if n, ok := web.Decode[int](w, request("{}"), 256); ok || n != 0 {
		t.Fatal("accepted non-struct type")
	}
	checkProblem(t, w, 500, "internal")
	for _, invalid := range []string{
		"", "null", "[]", "{", "{} null", "{} trailing",
		`{"Count":1}`, `{"count":1,"extra":2}`, `{"count":1,"count":2}`,
		`{"count":1,"\u0063ount":2}`, `{"count":"1"}`, `{"count":1.0}`, `{"count":1e0}`,
		"{\"label\":\"\xff\"}",
	} {
		w := httptest.NewRecorder()
		if dst, ok := web.Decode[input](w, request(invalid), 256); ok || dst != (input{}) {
			t.Fatalf("accepted or partially published %q", invalid)
		}
		checkProblem(t, w, 400, "invalid_request")
	}
}

func TestDecodeCountsActualBytesIncludingWhitespace(t *testing.T) {
	const body = " \n{\"count\":0}\t"
	for _, length := range []int64{-1, int64(len(body))} {
		r := request(body)
		r.ContentLength = length
		r.Header.Set("Content-Type", "application/json; charset=UTF-8")
		w := httptest.NewRecorder()
		dst, ok := web.Decode[input](w, r, int64(len(body)))
		if !ok || dst.Label != nil || dst.Count == nil || *dst.Count != 0 {
			t.Fatalf("expected a fresh object at the exact limit, got %+v %s", dst, w.Body)
		}
		r = request(body)
		r.ContentLength = length
		if dst, ok := web.Decode[input](w, r, int64(len(body)-1)); ok || dst != (input{}) {
			t.Fatal("accepted oversized body")
		}
		checkProblem(t, w, 413, "too_large")
	}
}

func TestDecodeRejectsUnsupportedRepresentation(t *testing.T) {
	for _, h := range []http.Header{
		{},
		{"Content-Type": {"text/plain"}},
		{"Content-Type": {"application/json; charset=iso-8859-1"}},
		{"Content-Type": {"application/json; charset*=bad"}},
		{"Content-Type": {"application/json; charset*0=utf-; charset*1=8"}},
		{"Content-Type": {"application/json; charset=iso-8859-1; charset*=utf-8''utf-8"}},
		{"Content-Type": {"application/json; charset=utf-8; charset=utf-8"}},
		{"Content-Type": {"application/json", "text/plain"}},
		{"Content-Type": {"application/json"}, "Content-Encoding": {"gzip"}},
	} {
		r := request("{}")
		r.Header = h
		w := httptest.NewRecorder()
		if dst, ok := web.Decode[input](w, r, 256); ok || dst != (input{}) {
			t.Errorf("accepted headers %v", h)
			continue
		}
		checkProblem(t, w, 415, "unsupported_media_type")
	}
}
