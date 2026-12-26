//go:build integration

package main_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"testing"
)

type call struct {
	method, path, token, body, key string
	headers                        http.Header
}

func (s *site) request(t *testing.T, proc replica, c call) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), c.method, proc.url+c.path, strings.NewReader(c.body))
	check(t, err)
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	if c.body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.key != "" {
		req.Header.Set("Idempotency-Key", c.key)
	}
	for k, values := range c.headers {
		for _, v := range values {
			req.Header.Add(k, v)
		}
	}
	res, err := s.client.Do(req)
	check(t, err)
	defer func() { check(t, res.Body.Close()) }()
	data, err := io.ReadAll(res.Body)
	check(t, err)
	return res, data
}

func (s *site) expect(t *testing.T, proc replica, c call, status int, want string) {
	t.Helper()
	res, data := s.request(t, proc, c)
	if res.StatusCode != status || res.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("%s %s got %d cache=%q, want %d no-store", c.method, c.path, res.StatusCode, res.Header.Get("Cache-Control"), status)
	}
	if status == 200 {
		got, expected := jsontext.Value(data), jsontext.Value(want)
		if res.Header.Get("Content-Type") != "application/json; charset=utf-8" || got.Canonicalize() != nil || expected.Canonicalize() != nil || string(got) != string(expected) {
			t.Fatalf("unexpected success body or media type at %s", c.path)
		}
		return
	}
	var problem struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
		Title  string `json:"title"`
	}
	if res.Header.Get("Content-Type") != "application/problem+json" || json.Unmarshal(data, &problem, json.RejectUnknownMembers(true)) != nil || problem.Code != want || problem.Status != status || problem.Title == "" {
		t.Fatalf("expected %d %s problem at %s", status, want, c.path)
	}
	if status == 401 && res.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("missing Bearer challenge")
	}
	if status == 405 && res.Header.Get("Allow") != "POST" {
		t.Fatal("wrong allowed methods")
	}
}

func TestProtectedNotes(t *testing.T) {
	s := newSite(t)
	s.exec(t, `INSERT INTO app.note(space_id,id,title,revision,subtitle) VALUES(1,42,'first',9007199254740993,'private'),(2,42,'other',7,NULL)`)
	p := s.serve(t)
	alice := s.issuer.Access(t, "alice", "session", "notes-api")
	get := call{method: "GET", path: "/v2/notes/42", token: alice}
	s.expect(t, p, get, 200, `{"title":"first","revision":"9007199254740993"}`)
}
