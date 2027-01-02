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
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/files/filecleanup"
	"example.com/backend/internal/platform/files/fileflow"
	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/service/budget"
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
		Delete  s3store.Config
		Worker  postgres.Config
		Restart bool
	}
	raw, err := os.ReadFile("config.json")
	check(err)
	check(json.Unmarshal(raw, &cfg))
	var files *fileflow.Files
	resources, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		files, err = fileflow.Attach(scope, cfg.API, service.Server{MaxBytes: 1024, TimeoutMillis: 3500}, budget.DefaultWrite(), fileflow.Limits{PutBytes: 1024, ReadBytes: 1024})
		return err
	})
	defer func() { check(resources.Close(ctx)) }()
	check(err)
	app, err := postgres.NewPool(ctx, "workshop", cfg.App)
	check(err)
	defer app.Close()
	const key = "attachments/acts/1"
	obj := s3store.Object{Key: key, Size: 6, SHA256: sha256.Sum256([]byte("signed"))}
	problem := func(_ context.Context, w http.ResponseWriter, err error) {
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			w.WriteHeader(http.StatusNotFound)
		case errors.Is(err, fileflow.ErrContentMismatch):
			w.WriteHeader(http.StatusUnprocessableEntity)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}
	const visible = " FROM app.act WHERE visible AND employee=$1 AND object_key=$2 AND next_cleanup_at IS NULL"
	upload, err := fileflow.Upload(files, func(ctx context.Context, actor, id string) (fileflow.Target, error) {
		target := fileflow.Target{Object: obj}
		err := app.QueryRow(ctx, "SELECT signed"+visible, actor, id).Scan(&target.AlreadyAccepted)
		return target, err
	}, func(ctx context.Context, actor, id string, seen fileflow.Observation) error {
		return postgres.Transact(ctx, app, func(tx pgx.Tx) error {
			current := fileflow.Target{Object: obj}
			if err := tx.QueryRow(ctx, "SELECT signed"+visible+" FOR UPDATE", actor, id).Scan(&current.AlreadyAccepted); err != nil {
				return err
			}
			bind, err := seen.ShouldBind(current)
			if err != nil || !bind {
				return err
			}
			_, err = tx.Exec(ctx, "UPDATE app.act SET signed=true WHERE object_key=$1", id)
			return err
		})
	}, problem)
	check(err)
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
		files.Download(w, r, func(ctx context.Context) (s3store.Object, error) {
			v := obj
			err := app.QueryRow(ctx, "SELECT object_key"+visible+" AND signed", actor, key).Scan(&v.Key)
			return v, err
		}, problem)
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
		send("PUT", "wrong!", 422, "")
		send("PUT", "signed", 503, "")
		send("PUT", "signed", 204, "")
		send("GET", "", 404, "")
	}
	if cfg.Restart {
		send("PUT", "signed", 204, "")
		send("GET", "", 200, "signed")
	}
	storage, err := s3store.New(cfg.API)
	check(err)
	defer storage.CloseIdleConnections()
	abandoned, err := storage.PutVerified(ctx, "attachments/acts/abandoned", []byte("draft"))
	check(err)
	pool, err := postgres.NewWorkerPool(ctx, "workshop", cfg.Worker)
	check(err)
	defer pool.Close()
	var worker *filecleanup.Worker
	life, err := proc.Assemble(func(scope *proc.Scope) error {
		var err error
		worker, err = filecleanup.Open(scope, filecleanup.Config{HistoryVerified: true, DeleteObjects: true, S3: cfg.Delete}, filecleanup.Policy{
			CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
				return jobs.CheckAccess(ctx, pool, "SELECT has_column_privilege('app.act','next_cleanup_at','UPDATE')")
			},
			PreviewSQL: "SELECT count(*) FROM app.act WHERE NOT signed AND NOT visible AND (next_cleanup_at IS NULL OR next_cleanup_at<=now())",
			ExpireTx: func(ctx context.Context, tx pgx.Tx, limit int) (filecleanup.Expiry, error) {
				tag, err := tx.Exec(ctx, `UPDATE app.act SET next_cleanup_at=now() WHERE object_key IN
 (SELECT object_key FROM app.act WHERE NOT signed AND NOT visible AND next_cleanup_at IS NULL LIMIT $1 FOR UPDATE SKIP LOCKED)`, limit)
				return filecleanup.Expiry{Expired: tag.RowsAffected()}, err
			},
		})
		return err
	})
	check(err)
	defer func() { check(life.Close(ctx)) }()
	runBatch, err := worker.Bind(ctx, pool)
	check(err)
	report, err := runBatch(ctx, 2)
	check(err)
	if report.Deleted != 1 || (report.Expired == 1) == cfg.Restart {
		t.Fatalf("cleanup after restart=%v: %+v", cfg.Restart, report)
	}
	if _, err := storage.ReadVerified(ctx, abandoned, 1024); !errors.Is(err, s3store.ErrNotFound) {
		t.Fatalf("abandoned file survived: %v", err)
	}
	_, err = storage.ReadVerified(ctx, obj, 1024)
	check(err)
}
