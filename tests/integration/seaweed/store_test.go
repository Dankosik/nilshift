//go:build integration

package seaweed_test

import (
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"example.com/backend/internal/platform/files/s3store"
	"example.com/backend/tests/fixtures/seaweed"
)

func testStore(t *testing.T, s *seaweed.Server) {
	proxy := s.Proxy(t, nil)
	proxy.Offline.Store(true)
	file := func(value string) string {
		path := filepath.Join(t.TempDir(), "key")
		check(t, os.WriteFile(path, []byte(value), 0o600))
		return path
	}
	open := func(role aws.Credentials) *s3store.Store {
		store, err := s3store.New(s3store.Config{
			Endpoint: proxy.Endpoint, Region: seaweed.Region, Bucket: seaweed.Bucket, CAFile: proxy.CAFile,
			AccessKeyIDFile: file(role.AccessKeyID), SecretAccessKeyFile: file(role.SecretAccessKey),
			RequestTimeoutMillis: 5000,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.CloseIdleConnections)
		return store
	}
	api := open(s.API)
	if proxy.Requests.Load() != 0 {
		t.Fatal("startup contacted storage")
	}
	ctx := t.Context()
	key := "attachments/" + rand.Text()
	if obj, err := api.PutVerified(ctx, key, []byte("offline")); obj != (s3store.Object{}) || !errors.Is(err, s3store.ErrUnavailable) || proxy.Requests.Load() != 1 {
		t.Fatal("offline PUT published an object or retried")
	}
	proxy.Offline.Store(false)
	first := rand.Text()
	obj, err := api.PutVerified(ctx, key, []byte(first))
	if err != nil {
		t.Fatal(err)
	}
	if obj.Key != key || obj.Size != int64(len(first)) || obj.SHA256 != sha256.Sum256([]byte(first)) || proxy.Requests.Load() != 2 {
		t.Fatal("unexpected object or readback")
	}
	replay, err := api.PutVerified(ctx, key, []byte(first))
	if err != nil {
		t.Fatal(err)
	}
	if replay != obj || proxy.Requests.Load() != 4 {
		t.Fatal("missing verification of existing object")
	}
	if _, err := api.PutVerified(ctx, key, []byte(rand.Text())); !errors.Is(err, s3store.ErrIntegrity) {
		t.Fatalf("conflicting contents: %v", err)
	}
	got, err := api.ReadVerified(ctx, obj, obj.Size)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != first {
		t.Fatal("overwritten object")
	}
	worker := open(s.Worker)
	check(t, worker.Delete(ctx, key))
	check(t, worker.Delete(ctx, key))
	if got, err := api.ReadVerified(ctx, obj, obj.Size); got != nil || !errors.Is(err, s3store.ErrNotFound) {
		t.Fatalf("deleted object: %v", err)
	}
}
