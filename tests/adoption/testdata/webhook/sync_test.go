//go:build integration

package sync_test

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/internal/platform/webhook/svix"
	"example.com/backend/internal/platform/webhook/svix/svixtest"
)

func TestLocalEffect(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	roleConfig := func(role string) postgres.Config {
		t.Helper()
		raw, err := os.ReadFile(role + ".json")
		check(err)
		var cfg postgres.Config
		check(json.Unmarshal(raw, &cfg))
		return cfg
	}
	cfg := roleConfig("migrator")
	cfg.MaxConns = 1
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	migrator, err := postgres.NewMigrationPool(startup, "counter", cfg)
	check(err)
	defer migrator.Close()
	_, err = migrator.Exec(ctx, `CREATE TABLE app.receipts (source text, event_id text, PRIMARY KEY(source, event_id));
		CREATE TABLE app.counter (total integer NOT NULL);
		INSERT INTO app.counter VALUES (0);
		GRANT INSERT ON app.receipts TO counter_app`)
	check(err)
	pool, err := postgres.NewPool(startup, "counter", roleConfig("app"))
	check(err)
	defer pool.Close()
	secret := make([]byte, 32)
	_, err = rand.Read(secret)
	check(err)
	key := "whsec_" + base64.StdEncoding.EncodeToString(secret)
	verifier, err := svix.New("counter:test", key)
	check(err)
	server := httptest.NewServer(counterHandler(pool, verifier))
	defer server.Close()
	post := func(signed bool, want int) {
		t.Helper()
		body := `{"type":"visit"}`
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/visit", strings.NewReader(body))
		check(err)
		if signed {
			req.Header = svixtest.Headers(secret, "msg_visit", time.Now(), []byte(body))
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(req)
		check(err)
		defer func() { check(resp.Body.Close()) }()
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		check(err)
		if resp.StatusCode != want {
			t.Fatalf("POST returned %d, want %d", resp.StatusCode, want)
		}
	}
	assertCount := func(want int) {
		t.Helper()
		var count, receipts int
		check(migrator.QueryRow(ctx, "SELECT total, (SELECT count(*) FROM app.receipts) FROM app.counter").Scan(&count, &receipts))
		if count != want || receipts != want {
			t.Fatalf("count=%d receipts=%d, want both %d", count, receipts, want)
		}
	}
	post(false, http.StatusBadRequest)
	post(true, http.StatusServiceUnavailable)
	assertCount(0)
	_, err = migrator.Exec(ctx, "GRANT SELECT, UPDATE ON app.counter TO counter_app")
	check(err)
	post(true, http.StatusOK)
	post(true, http.StatusOK)
	assertCount(1)
}

func counterHandler(pool *pgxpool.Pool, verifier *svix.Verifier) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /visit", func(w http.ResponseWriter, r *http.Request) {
		body, ok := web.ReadJSONBody(w, r, 1024)
		if !ok {
			return
		}
		id, err := verifier.Verify(r.Header, body)
		var event struct {
			Type string `json:"type"`
		}
		if err != nil || json.Unmarshal(body, &event) != nil || event.Type != "visit" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		ctx := r.Context()
		err = postgres.Transact(ctx, pool, func(tx pgx.Tx) error {
			add, err := tx.Exec(ctx, "INSERT INTO app.receipts VALUES ($1,$2) ON CONFLICT DO NOTHING", id.SourceID, id.EventID)
			if err != nil || add.RowsAffected() == 0 {
				return err
			}
			_, err = tx.Exec(ctx, "UPDATE app.counter SET total=total+1")
			return err
		})
		switch {
		case errors.Is(err, postgres.ErrCommitUnknown):
			web.OutcomeUnknown(w)
		case err != nil:
			web.Problem(w, http.StatusServiceUnavailable)
		default:
			w.WriteHeader(http.StatusOK)
		}
	})
	return mux
}
