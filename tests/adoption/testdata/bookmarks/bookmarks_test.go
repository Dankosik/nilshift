//go:build integration

package bookmarks_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pghttp"
	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/web/webtest"
)

func TestBookmark(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	app, control := database(t, ctx)
	issuer := bearertest.NewIssuer(t)
	profile := identity.Profile{ClientID: "reader", Audience: "library"}
	handler := issuer.Handler(t, profile, bookmarks(app))
	token := issuer.AccessToken(t, profile, "amy", "save")
	_, err := control.Exec(ctx, "INSERT INTO app.readers VALUES ($1,'amy')", issuer.URL)
	check(err)
	save := bearertest.Write{Method: "POST", Target: "https://library.test/bookmarks", Key: uuid.NewV4().String(), JSON: `{"title":"Emma"}`}
	type bookmark struct {
		ID, Issuer, Subject, Key, Title string
	}
	verify := func(want ...bookmark) {
		t.Helper()
		rows, err := control.Query(ctx, "SELECT id, issuer, subject, request_key, title FROM app.bookmarks ORDER BY title")
		check(err)
		got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[bookmark])
		check(err)
		if !slices.Equal(got, want) {
			t.Fatalf("bookmarks = %v, want %v", got, want)
		}
	}
	if r := save.Send(ctx, handler, ""); r.Code != 401 || r.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("anonymous request got %d", r.Code)
	}
	wrong := issuer.AccessToken(t, identity.Profile{ClientID: "reader", Audience: "archive"}, "amy", "save")
	if r := save.Send(ctx, handler, wrong); r.Code != 401 {
		t.Fatalf("wrong audience got %d", r.Code)
	}
	if r := save.Send(ctx, handler, issuer.AccessToken(t, profile, "amy", "read")); r.Code != 403 {
		t.Fatalf("read-only token got %d", r.Code)
	}
	verify()

	lost, err := webtest.LoseReply(handler, save.Request(ctx, token))
	check(err)
	var id string
	check(json.Unmarshal(lost.Body, &id))
	if lost.StatusCode != http.StatusCreated || id == "" {
		t.Fatalf("lost response %d %q", lost.StatusCode, id)
	}
	first := bookmark{id, issuer.URL, "amy", save.Key, "Emma"}
	verify(first)
	if r := save.Send(ctx, handler, token); r.Code != 201 || r.Body.String() != string(lost.Body) {
		t.Fatalf("replay got %d %s", r.Code, r.Body)
	}
	verify(first)

	next := save
	next.Key, next.JSON = uuid.NewV4().String(), `{"title":"Persuasion"}`
	table := pgx.Identifier{"app", "bookmarks"}
	replies, err := postgrestest.ConcurrentHTTPWrites(ctx, app, control, table, handler,
		next.Request(ctx, token), next.Request(ctx, token))
	check(err)
	if len(replies) != 2 {
		t.Fatalf("got %d replies, want two", len(replies))
	}
	if replies[0].Code != 201 || replies[1].Code != 201 || replies[0].Body.String() != replies[1].Body.String() {
		t.Fatalf("expected identical creations, got %d %s and %d %s", replies[0].Code, replies[0].Body, replies[1].Code, replies[1].Body)
	}
	var secondID string
	check(json.Unmarshal(replies[0].Body.Bytes(), &secondID))
	second := bookmark{secondID, issuer.URL, "amy", next.Key, "Persuasion"}
	verify(first, second)

	_, err = control.Exec(ctx, "DELETE FROM app.readers WHERE issuer=$1 AND subject='amy'", issuer.URL)
	check(err)
	if r := save.Send(ctx, handler, token); r.Code != 403 || strings.Contains(r.Body.String(), id) {
		t.Fatalf("revoked replay got %d %s", r.Code, r.Body)
	}
	if _, err := postgrestest.ConcurrentHTTPWrites(ctx, app, control, table, handler,
		save.Request(ctx, token), next.Request(ctx, token)); err == nil {
		t.Fatal("write barrier accepted two refused requests")
	}
	verify(first, second)
}

func database(t *testing.T, ctx context.Context) (*pgxpool.Pool, *pgx.Conn) {
	t.Helper()
	config := func(role string) postgres.Config {
		raw, err := os.ReadFile(role + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var cfg postgres.Config
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	app, err := postgres.NewPool(ctx, "library", config("app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(app.Close)
	cfg := config("migrator")
	cfg.MaxConns = 1
	owner, err := postgres.NewMigrationPool(ctx, "library", cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	conn, err := owner.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	return app, conn.Conn()
}

func bookmarks(pool *pgxpool.Pool) web.Routes {
	policy := bearer.ActorPolicy([]string{"save"}, func(ctx context.Context, user identity.Access) (identity.Access, error) {
		var allowed bool
		err := pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM app.readers WHERE issuer=$1 AND subject=$2)", user.Issuer, user.Subject).Scan(&allowed)
		if err == nil && !allowed {
			err = web.StatusError(http.StatusForbidden)
		}
		return user, err
	}, pghttp.Problems(nil))
	type book struct {
		Title string `json:"title"`
	}
	save := func(ctx context.Context, user identity.Access, key string, b book) (string, error) {
		_, err := pool.Exec(ctx, `INSERT INTO app.bookmarks(issuer,subject,request_key,title)
			VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`, user.Issuer, user.Subject, key, b.Title)
		if err != nil {
			return "", err
		}
		var id string
		err = pool.QueryRow(ctx, `SELECT id FROM app.bookmarks WHERE issuer=$1 AND subject=$2 AND request_key=$3 AND title=$4`,
			user.Issuer, user.Subject, key, b.Title).Scan(&id)
		return id, err
	}
	return web.Routes{
		Policies: map[string]web.RoutePolicy{"save": policy.Route()},
		Register: func(register web.RegisterRoute, _ web.BindingErrorHandler) {
			register("POST /bookmarks", "save", []string{"save"}, func(w http.ResponseWriter, r *http.Request) {
				httpcommand.RunJSON(policy, w, r, 1024, save,
					func(w http.ResponseWriter, id string) { web.JSON(w, http.StatusCreated, id) })
			})
		},
	}
}
