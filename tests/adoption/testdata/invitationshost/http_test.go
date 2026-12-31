package host_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/web/webtest"
)

func (e endpoint) send(ctx context.Context, q bearertest.Write, token string) (webtest.LostReply, error) {
	q.Target = e.url + q.Target
	req := q.Request(ctx, token)
	resp, err := e.client.Transport.RoundTrip(req)
	if err != nil {
		return webtest.LostReply{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return webtest.LostReply{StatusCode: resp.StatusCode, Header: resp.Header, Body: body}, err
}

func (e endpoint) call(t *testing.T, ctx context.Context, q bearertest.Write, token string, status int) webtest.LostReply {
	t.Helper()
	r, err := e.send(ctx, q, token)
	check(t, err)
	if r.StatusCode != status || r.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("%s %s %s: got %d %v %s, want %d", e.name, q.Method, q.Target, r.StatusCode, r.Header, r.Body, status)
	}
	return r
}

func (e endpoint) refuse(t *testing.T, ctx context.Context, q bearertest.Write, token string, status int, code string) {
	t.Helper()
	r := e.call(t, ctx, q, token, status)
	var p struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
		Title  string `json:"title"`
	}
	check(t, json.Unmarshal(r.Body, &p, json.RejectUnknownMembers(true)))
	var challenge []string
	if status == http.StatusUnauthorized {
		challenge = []string{"Bearer"}
	}
	if p.Status != status || p.Code != code || r.Header.Get("Content-Type") != "application/problem+json" ||
		!slices.Equal(r.Header.Values("WWW-Authenticate"), challenge) ||
		len(r.Header.Values("Location")) != 0 || len(r.Header.Values("Idempotency-Replayed")) != 0 ||
		(status == 403 || status == 404) && p.Title != http.StatusText(status) {
		t.Fatalf("%s %s %s: got %v %s, want %s without a result", e.name, q.Method, q.Target, r.Header, r.Body, code)
	}
}

type observedBody struct {
	io.ReadCloser
	reads, eof int
}

func (b *observedBody) Read(buf []byte) (int, error) {
	b.reads++
	n, err := b.ReadCloser.Read(buf)
	if errors.Is(err, io.EOF) {
		b.eof++
	}
	return n, err
}

func (e endpoint) checkAccess(t *testing.T, ctx context.Context, q bearertest.Write, token, readOnly string) {
	t.Helper()
	for _, tc := range []struct {
		name, challenge string
		status          int
		edit            func(*http.Request)
	}{
		{"missing", "Bearer", 401, func(r *http.Request) { r.Header.Del("Authorization") }},
		{"invalid", `Bearer error="invalid_token"`, 401, func(r *http.Request) { r.Header.Set("Authorization", "Bearer invalid") }},
		{"duplicate", "Bearer", 401, func(r *http.Request) { r.Header.Add("Authorization", "Bearer "+token) }},
		{"session", "Bearer", 401, func(r *http.Request) { r.AddCookie(&http.Cookie{Name: identity.SessionCookie, Value: "session"}) }},
		{"insufficient scope", "", 403, func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+readOnly) }},
		{"duplicate key", "", 400, func(r *http.Request) { r.Header.Add("Idempotency-Key", r.Header.Get("Idempotency-Key")) }},
		{"query", "", 400, func(r *http.Request) { r.URL.RawQuery = "extra=1" }},
		{"empty query", "", 400, func(r *http.Request) { r.URL.ForceQuery = true }},
		{"method", "", 405, func(r *http.Request) { r.Method = http.MethodPut }},
		{"absent", "", 404, func(r *http.Request) { r.URL.Path = "/absent" }},
		{"unauthenticated redirect", "Bearer", 401, func(r *http.Request) {
			r.Header.Del("Authorization")
			r.URL.Path = "/v1//invitations"
		}},
		{"allowed", "", 201, func(*http.Request) {}},
	} {
		req := q.Request(ctx, token)
		tc.edit(req)
		body := &observedBody{ReadCloser: req.Body}
		req.Body = body
		rec := httptest.NewRecorder()
		e.handler.ServeHTTP(rec, req)
		if rec.Code != tc.status || rec.Header().Get("WWW-Authenticate") != tc.challenge ||
			rec.Header().Get("Cache-Control") != "no-store" ||
			tc.status == 405 && rec.Header().Get("Allow") != "POST" ||
			tc.status == 201 && body.eof != 1 ||
			tc.status != 201 && (body.reads != 0 || len(rec.Header().Values("Location")) != 0 || len(rec.Header().Values("Idempotency-Replayed")) != 0) {
			t.Errorf("%s %s: HTTP %d headers %v, reads %d, EOFs %d", e.name, tc.name, rec.Code, rec.Header(), body.reads, body.eof)
		}
	}
	for _, raw := range []string{
		`{"email":"alex@example.test","extra":true}`,
		`{"email":"alex@example.test","email":"alex@example.test"}`,
		`{"Email":"alex@example.test"}`, q.JSON + "{}",
	} {
		bad := q
		bad.JSON = raw
		e.refuse(t, ctx, bad, token, 400, "invalid_request")
	}
	for _, suffix := range []string{"?", "?extra=1"} {
		bad := q
		bad.Target += suffix
		e.refuse(t, ctx, bad, token, 400, "invalid_request")
	}
	large := q
	large.JSON += strings.Repeat(" ", bodyLimit)
	e.refuse(t, ctx, large, token, 413, "too_large")
}
