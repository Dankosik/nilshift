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
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"example.com/backend/internal/platform/s3store"
	"example.com/backend/tests/fixtures/seaweed"
)

func TestStore(t *testing.T) {
	s := seaweed.Start(t)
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
		check(t, err)
		t.Cleanup(store.CloseIdleConnections)
		return store
	}
	api := open(s.API)
	if proxy.Requests.Load() != 0 {
		t.Fatal("startup contacted storage")
	}
	ctx := t.Context()
	key := "attachments/" + rand.Text()
	if err := api.CheckVersioning(ctx); !errors.Is(err, s3store.ErrUnavailable) {
		t.Fatal("offline profile accepted")
	}
	if obj, err := api.PutVerified(ctx, key, []byte("offline")); obj != (s3store.ObjectVersion{}) || !errors.Is(err, s3store.ErrUnavailable) || proxy.Requests.Load() != 2 {
		t.Fatal("offline PUT published a version or retried")
	}
	proxy.Offline.Store(false)
	check(t, api.CheckVersioning(ctx))
	first, second := rand.Text(), rand.Text()+"-second"
	v1, err := api.PutVerified(ctx, key, []byte(first))
	check(t, err)
	v2, err := api.PutVerified(ctx, key, []byte(second))
	check(t, err)
	if v1.VersionID == v2.VersionID {
		t.Fatal("version reused")
	}
	verify := func(obj s3store.ObjectVersion, want string) {
		t.Helper()
		if obj.Key != key || obj.VersionID == "" || obj.VersionID == "null" || obj.Size != int64(len(want)) || obj.SHA256 != sha256.Sum256([]byte(want)) {
			t.Fatal("version metadata differs from PUT")
		}
		got, err := api.ReadVerified(ctx, obj, int64(len(want)))
		check(t, err)
		if string(got) != want {
			t.Fatal("version content differs from PUT")
		}
	}
	verify(v1, first)
	verify(v2, second)
	worker := open(s.Worker)
	_, err = worker.Client().DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(seaweed.Bucket), Key: &key, VersionId: &v1.VersionID,
	})
	check(t, err)
	if got, err := api.ReadVerified(ctx, v1, v1.Size); got != nil || !errors.Is(err, s3store.ErrNotFound) {
		t.Fatalf("deleted version returned bytes or wrong outcome: %v", err)
	}
	verify(v2, second)
}
