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
	w599 := httptest.NewRecorder()
	web.WriteProblem(w599, 599, "network_timeout", "Network connect timeout")
	checkProblem(t, w599, 599, "network_timeout")
}

func TestValidationProblem(t *testing.T) {
	validField := web.FieldError{Field: "email", Code: "invalid_format"}
	for _, tc := range []struct {
		name        string
		status      int
		code, title string
		fields      []web.FieldError
	}{
		{"status_ok", 200, "invalid_request", "Invalid request", []web.FieldError{validField}},
		{"status_conflict", 409, "conflict", "Conflict", []web.FieldError{validField}},
		{"status_internal", 500, "internal", "Internal", []web.FieldError{validField}},
		{"empty_code", 400, "", "Invalid request", []web.FieldError{validField}},
		{"empty_title", 400, "invalid_request", "", []web.FieldError{validField}},
		{"whitespace_title", 400, "invalid_request", "   ", []web.FieldError{validField}},
		{"padded_title", 400, "invalid_request", " Invalid request ", []web.FieldError{validField}},
		{"control_title", 400, "invalid_request", "Invalid\nrequest", []web.FieldError{validField}},
		{"space_code", 400, "invalid request", "Invalid request", []web.FieldError{validField}},
		{"control_code", 400, "invalid\nrequest", "Invalid request", []web.FieldError{validField}},
		{"invalid_utf8_code", 400, "invalid\xff", "Invalid request", []web.FieldError{validField}},
		{"bad_utf8_title", 422, "validation_failed", "truncated \xc3", []web.FieldError{validField}},
		{"empty_fields", 422, "validation_failed", "Validation failed", nil},
		{"empty_field_name", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "", Code: "required"}}},
		{"empty_field_code", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email", Code: ""}}},
		{"space_in_field", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "user email", Code: "required"}}},
		{"space_in_code", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email", Code: "too long"}}},
		{"control_in_field", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email\n", Code: "required"}}},
		{"control_in_field_code", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email", Code: "req\t"}}},
		{"invalid_utf8_field", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email\xff", Code: "required"}}},
		{"invalid_utf8_field_code", 422, "validation_failed", "Validation failed", []web.FieldError{{Field: "email", Code: "bad\xff"}}},
		{"second_field_invalid", 422, "validation_failed", "Validation failed", []web.FieldError{validField, {Field: "name", Code: ""}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			w.Header().Set("X-Private", "secret")
			web.WriteValidationProblem(w, tc.status, tc.code, tc.title, tc.fields...)
			checkProblem(t, w, 500, "internal")
			if w.Result().Header.Get("X-Private") != "" {
				t.Errorf("invalid validation problem retained pending headers")
			}
		})
	}

	for _, status := range []int{http.StatusBadRequest, http.StatusUnprocessableEntity} {
		w := httptest.NewRecorder()
		w.Header().Set("Location", "/stale")
		fields := []web.FieldError{
			{Field: "email", Code: "invalid_format"},
			{Field: "items[0].quantity", Code: "out_of_range"},
		}
		web.WriteValidationProblem(w, status, "validation_failed", "Validation failed", fields...)
		if w.Code != status || w.Header().Get("Content-Type") != "application/problem+json" || w.Result().Header.Get("Location") != "" {
			t.Fatalf("status %d headers=%v", w.Code, w.Header())
		}
		var doc struct {
			Status int              `json:"status"`
			Code   string           `json:"code"`
			Title  string           `json:"title"`
			Errors []web.FieldError `json:"errors"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &doc, json.RejectUnknownMembers(true)); err != nil {
			t.Fatalf("decode validation problem: %v", err)
		}
		if doc.Status != status || doc.Code != "validation_failed" || doc.Title != "Validation failed" ||
			len(doc.Errors) != 2 || doc.Errors[0] != fields[0] || doc.Errors[1] != fields[1] {
			t.Fatalf("unexpected validation problem doc: %+v", doc)
		}
	}

	api, err := web.APIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/validate" {
			web.WriteValidationProblem(w, http.StatusUnprocessableEntity, "validation_failed", "Validation failed", validField)
			return
		}
		web.Problem(w, http.StatusForbidden)
		web.WriteValidationProblem(w, http.StatusUnprocessableEntity, "validation_failed", "Validation failed", validField)
	}))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	api.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", http.NoBody))
	checkProblem(t, w, http.StatusForbidden, "forbidden")

	w422 := httptest.NewRecorder()
	api.ServeHTTP(w422, httptest.NewRequest(http.MethodPost, "/validate", http.NoBody))
	if w422.Code != http.StatusUnprocessableEntity || w422.Header().Get("Cache-Control") != "no-store" || w422.Header().Get("Content-Type") != "application/problem+json" {
		t.Fatalf("APIHandler 422 = %d headers=%v", w422.Code, w422.Header())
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
	nilBody := request("")
	nilBody.Body = nil
	w = httptest.NewRecorder()
	if dst, ok := web.Decode[input](w, nilBody, 256); ok || dst != (input{}) {
		t.Fatal("accepted nil body")
	}
	checkProblem(t, w, 400, "invalid_request")
	binReq := httptest.NewRequest(http.MethodPut, "/", http.NoBody)
	binReq.Header.Set("Content-Type", "application/octet-stream")
	binReq.Body = nil
	w = httptest.NewRecorder()
	if body, ok := web.ReadBinary(w, binReq, 256); !ok || len(body) != 0 {
		t.Fatalf("ReadBinary(nil body) = (%q, %t), want empty ok", body, ok)
	}
}

func TestDecodeCountsActualBytesIncludingWhitespace(t *testing.T) {
	const body = " \n{\"count\":0}\t"
	for _, contentType := range []string{"Application/JSON", "application/json; charset=UTF-8"} {
		for _, length := range []int64{-1, int64(len(body))} {
			r := request(body)
			r.ContentLength = length
			r.Header.Set("Content-Type", contentType)
			w := httptest.NewRecorder()
			dst, ok := web.Decode[input](w, r, int64(len(body)))
			if !ok || dst.Label != nil || dst.Count == nil || *dst.Count != 0 {
				t.Fatalf("%q: expected a fresh object at the exact limit, got %+v %s", contentType, dst, w.Body)
			}
			r = request(body)
			r.ContentLength = length
			r.Header.Set("Content-Type", contentType)
			if dst, ok := web.Decode[input](w, r, int64(len(body)-1)); ok || dst != (input{}) {
				t.Fatalf("%q: accepted oversized body", contentType)
			}
			checkProblem(t, w, 413, "too_large")
		}
	}
}

func TestDecodeRejectsUnsupportedRepresentation(t *testing.T) {
	for _, h := range []http.Header{
		{},
		{"Content-Type": {"text/plain"}},
		{"Content-Type": {"application/json; charset=iso-8859-1"}},
		{"Content-Type": {"application/json; charset=utf-8; version=1"}},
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
