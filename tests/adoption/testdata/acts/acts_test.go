//go:build integration

package acts_test

import (
	"context"
	"crypto/sha256"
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

	"example.com/backend/internal/platform/fileflow"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/s3store"
)

func TestSignedAct(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var cfg struct {
		API     s3store.Config
		App     postgres.Config
		Restart bool
	}
	raw, err := os.ReadFile("config.json")
	check(err)
	check(json.Unmarshal(raw, &cfg))
	var files *fileflow.Files
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		files, err = fileflow.Attach(scope, cfg.API, fileflow.Limits{PutBytes: 1024, ReadBytes: 1024, BindReserve: time.Second})
		return err
	})
	defer func() { check(resources.Close(ctx)) }()
	check(err)
	app, err := postgres.NewPool(ctx, "workshop", cfg.App)
	check(err)
	defer app.Close()
	const key = "attachments/acts/1"
	digest := sha256.Sum256([]byte("signed"))
	upload := fileflow.Upload(files, func(ctx context.Context, actor, id string) (fileflow.Target, error) {
		target := fileflow.Target{Key: key, Size: 6, SHA256: digest}
		err := app.QueryRow(ctx, "SELECT signed FROM app.act WHERE visible AND employee=$1 AND object_key=$2", actor, id).Scan(&target.AlreadyAccepted)
		return target, err
	}, func(ctx context.Context, actor, id string, seen fileflow.Observation) error {
		_, uploaded := seen.UploadedObject()
		tag, err := app.Exec(ctx, "UPDATE app.act SET signed=true WHERE visible AND employee=$1 AND object_key=$2 AND (signed OR $3) AND $4", actor, id, uploaded, seen.ContentMatches())
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("act unavailable")
		}
		return err
	}, func(_ context.Context, w http.ResponseWriter, _ error) { w.WriteHeader(http.StatusServiceUnavailable) })
	mux := http.NewServeMux()
	mux.HandleFunc("/act", func(w http.ResponseWriter, r *http.Request) {
		actor, password, ok := r.BasicAuth()
		if !ok || actor != "sam" || password != "fixture" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPut {
			upload(w, r, actor, key)
			return
		}
		data, err := files.ReadAuthorized(r.Context(), func(ctx context.Context) (s3store.Object, error) {
			v := s3store.Object{Key: key, Size: 6, SHA256: digest}
			err := app.QueryRow(ctx, "SELECT object_key FROM app.act WHERE signed AND employee=$1 AND visible AND object_key=$2", actor, key).Scan(&v.Key)
			return v, err
		})
		if errors.Is(err, pgx.ErrNoRows) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Disposition", "attachment")
		_, _ = w.Write(data)
	})
	server := httptest.NewTLSServer(mux)
	defer server.Close()
	send := func(method, body string, status int, want string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+"/act", strings.NewReader(body))
		check(err)
		req.SetBasicAuth("sam", "fixture")
		req.Header.Set("Content-Type", "application/octet-stream")
		reply, err := server.Client().Do(req)
		check(err)
		data, err := io.ReadAll(reply.Body)
		check(reply.Body.Close())
		check(err)
		if reply.StatusCode != status || string(data) != want || (reply.Header.Get("Content-Disposition") != "") != (want != "") {
			t.Fatalf("%s got %d and %d bytes", method, reply.StatusCode, len(data))
		}
	}
	if !cfg.Restart {
		send("PUT", "signed", 503, "")
		send("PUT", "signed", 204, "")
		send("GET", "", 404, "")
	}
	if cfg.Restart {
		send("PUT", "signed", 204, "")
		send("GET", "", 200, "signed")
	}
}
