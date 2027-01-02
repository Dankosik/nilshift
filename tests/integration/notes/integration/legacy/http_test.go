//go:build integration

package legacy

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/identitytest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/web/bearerapi"
	"example.com/backend/internal/platform/web/webtest"
	"example.com/backend/tests/integration/notes/internal/notes"
)

func TestNoGrant(t *testing.T) {
	if err := new(ServiceContext).run(t.Context()); !errors.Is(err, notes.ErrPermission) {
		t.Fatal("missing permission check was accepted")
	}
}

func TestLegacyRename(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	db := postgrestest.Start(t, "../../cmd/migrate")
	admin := db.MigratorConn(t)
	db.App.MaxConns = 1
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(startup, "notes", db.App)
	check(err)
	t.Cleanup(pool.Close)
	profile := identity.Profile{ClientID: "notes-web", Audience: "notes-api"}
	provider := identitytest.New(t, profile.ClientID, profile.Audience, "notes.read notes.write")
	trust, err := identity.NewTrust(identity.Config{
		Issuer: provider.Issuer, Roots: provider.Roots, Now: provider.Now, MaxBytes: 64 << 10,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second,
	})
	check(err)
	t.Cleanup(trust.Close)
	prior := alice
	t.Cleanup(func() { alice = prior })
	alice.Issuer = provider.Issuer
	_, err = admin.Exec(ctx, `INSERT INTO app.space_member(issuer,subject,space_id,actor,can_read,can_edit)
		VALUES($1,'alice',1,7,true,true)`, provider.Issuer)
	check(err)
	_, err = admin.Exec(ctx, "INSERT INTO app.note(space_id,id,title,revision) VALUES(1,42,'first',7)")
	check(err)

	cfg, err := service.Load[Config]("../notes.yaml")
	check(err)
	s := ServiceContext{Config: cfg, Notes: store{DB: pool}, allowed: func() bool { return true }}
	old, err := s.server()
	check(err)
	api, err := notes.Mount(pool, bearerapi.Config{MaxBytes: cfg.MaxBytes}, nil)
	check(err)
	current, err := bearer.Handler(trust, profile, api.Routes...)
	check(err)
	request := func(path, body string) *http.Request {
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	const key = "30000000-0000-4000-8000-000000000011"
	const body = `{"id":42,"expected":7,"title":"second","op":"` + key + `"}`
	lost, err := webtest.LoseReply(old, request("/v1/notes/rename", body))
	check(err)
	if lost.StatusCode != http.StatusOK || strings.TrimSpace(string(lost.Body)) != `{"revision":8}` {
		t.Fatalf("legacy response before disconnect = %d %s", lost.StatusCode, lost.Body)
	}

	rename := func(key, body string) *http.Request {
		r := request("/v2/notes/42/rename", body)
		r.Header.Set("Authorization", "Bearer "+provider.Access(t, "alice", "device", profile.Audience))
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
	check(json.Unmarshal(w.Body.Bytes(), &receipt))
	if w.Code != http.StatusOK || !receipt.Replayed || receipt.SavedRevision != "8" {
		t.Fatalf("recovery through the new endpoint = %d %+v", w.Code, receipt)
	}
	w = httptest.NewRecorder()
	old.ServeHTTP(w, request("/v1/notes/rename", body))
	if w.Code != http.StatusOK || w.Body.String() != string(lost.Body) {
		t.Fatalf("legacy replay = %d %s", w.Code, w.Body)
	}
	var intact bool
	check(admin.QueryRow(ctx, `SELECT title='third' AND revision=9 AND
		(SELECT count(*)=2 AND count(*) FILTER (WHERE actor=7 AND expected=7 AND op=$1 AND title='second')=1 FROM app.edit)
		FROM app.note WHERE space_id=1 AND id=42`, key).Scan(&intact))
	if !intact {
		t.Fatal("expected the original receipt and the later edit to survive both replays")
	}
}
