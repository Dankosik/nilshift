//go:build integration

package integration_test

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"example.com/backend/tests/fixtures/probe"
	"example.com/backend/tests/fixtures/seaweed"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func testSmallerAdmissionKeepsPriorFiles(t *testing.T, db database, bucket *seaweed.Server) {
	site := newSite(t, db)
	site.storage(t, bucket, nil)
	r := site.start(t)
	body := strings.Repeat("x", 1<<20)
	sum := sha256.Sum256([]byte(body))
	metadata, err := json.Marshal(api.UploadRequest{Filename: "large.bin", Size: int64(len(body)), Sha256: base64.StdEncoding.EncodeToString(sum[:])})
	check(t, err)
	key := uuid.New().String()
	original := r.send(t, r.post(t, "author", r.ticket, key, string(metadata)), 201, "")
	var created api.Created
	check(t, json.Unmarshal(original.Body, &created))
	check(t, r.Stop())
	site.config.NewUploadBytes = 512 << 10
	r = site.start(t)
	r.send(t, r.post(t, "author", r.ticket, uuid.New().String(), string(metadata)), 413, "too_large")
	replay := r.send(t, r.post(t, "author", r.ticket, key, string(metadata)), 201, "")
	if string(replay.Body) != string(original.Body) {
		t.Fatal("lost original admission")
	}
	start := time.Now()
	r.send(t, r.put(t, created.UploadID, body), 204, "")
	t.Logf("maximum PUT elapsed %s", time.Since(start))
	r.send(t, r.put(t, created.UploadID, body), 204, "")
	path := r.publish(t, created.UploadID)
	check(t, r.Stop())
	site.config.MaxBytes = 512 << 10
	r = site.start(t)
	got := probe.SendWith(r.client, r.request(t, "staff", http.MethodGet, path, ""), int64(len(body))+1)
	check(t, got.Err)
	if got.Status != http.StatusOK || string(got.Body) != body {
		t.Fatalf("download after reduced admission and PUT limit: %d / %d bytes", got.Status, len(got.Body))
	}
	check(t, r.Stop())
}
