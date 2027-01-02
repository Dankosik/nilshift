//go:build integration

package main_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/integration/notes/integration/legacy"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func (s *site) legacyRename(t *testing.T) {
	ctx := t.Context()
	appCfg := s.config.Postgres
	appCfg.MaxConns = 1
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "notes", appCfg)
	check(t, err)
	t.Cleanup(pool.Close)
	profile := identity.Profile{ClientID: "notes-web", Audience: "notes-api"}
	trust, err := identity.NewTrust(identity.Config{
		Issuer: s.issuer.Issuer, Roots: s.issuer.Roots, Now: s.issuer.Now, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second,
	})
	check(t, err)
	t.Cleanup(trust.Close)
	s.exec(t, "INSERT INTO app.note(space_id,id,title,revision) VALUES(1,42,'first',7)")

	cfg, err := service.Load[legacy.Config]("notes.yaml")
	check(t, err)
	old, err := legacy.RenameServer(cfg, pool, s.issuer.Issuer)
	check(t, err)
	api, err := notes.Mount(pool, bearerapi.Config{MaxBytes: cfg.MaxBytes}, nil)
	check(t, err)
	current, err := bearer.Handler(trust, profile, api.Routes...)
	check(t, err)
	request := func(path, body string) *http.Request {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	const key = "30000000-0000-4000-8000-000000000011"
	const body = `{"id":42,"expected":7,"title":"second","op":"` + key + `"}`
	lost, err := webtest.LoseReply(old, request("/v1/notes/rename", body))
	check(t, err)
	if lost.StatusCode != http.StatusOK || strings.TrimSpace(string(lost.Body)) != `{"revision":8}` {
		t.Fatalf("legacy response before disconnect = %d %s", lost.StatusCode, lost.Body)
	}

	rename := func(key, body string) *http.Request {
		r := request("/v2/notes/42/rename", body)
		r.Header.Set("Authorization", "Bearer "+s.issuer.Access(t, "alice", "device", profile.Audience))
		r.Header.Set("Idempotency-Key", `"`+key+`"`)
		return r
	}
	w := httptest.NewRecorder()
	current.ServeHTTP(w, rename("30000000-0000-4000-8000-000000000022", `{"expected":"8","title":"third"}`))
	if w.Code != http.StatusOK {
		t.Fatalf("later edit = %d", w.Code)
	}
	w = httptest.NewRecorder()
	current.ServeHTTP(w, rename(key, `{"expected":"7","title":"second"}`))
	var receipt struct {
		SavedRevision string `json:"savedRevision"`
		Replayed      bool   `json:"replayed"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &receipt))
	if w.Code != http.StatusOK || !receipt.Replayed || receipt.SavedRevision != "8" {
		t.Fatalf("recovery through the new endpoint = %d %+v", w.Code, receipt)
	}
	w = httptest.NewRecorder()
	old.ServeHTTP(w, request("/v1/notes/rename", body))
	if w.Code != http.StatusOK || w.Body.String() != string(lost.Body) {
		t.Fatalf("legacy replay = %d %s", w.Code, w.Body)
	}
	var intact bool
	check(t, s.admin.QueryRow(ctx, `SELECT title='third' AND revision=9 AND
		(SELECT count(*)=2 AND count(*) FILTER (WHERE actor=7 AND expected=7 AND op=$1 AND title='second')=1 FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=42`, key).Scan(&intact))
	if !intact {
		t.Fatal("expected the original receipt and the later edit to survive both replays")
	}
}
