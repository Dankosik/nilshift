package s3store_test

import (
	"encoding/pem"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"example.com/backend/internal/platform/s3store"
)

func config(t *testing.T, handler http.HandlerFunc) s3store.Config {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	file := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return s3store.Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "private-bucket",
		CAFile:          file("ca", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})),
		AccessKeyIDFile: file("access", []byte("accessCanary\n")), SecretAccessKeyFile: file("secret", []byte("secretCanary\n")),
		RequestTimeoutMillis: 3000,
	}
}

func openStore(t *testing.T, cfg s3store.Config) *s3store.Store {
	t.Helper()
	store, err := s3store.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.CloseIdleConnections)
	return store
}

func TestLocalConfig(t *testing.T) {
	var calls atomic.Int32
	cfg := config(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	openStore(t, cfg)
	for name, change := range map[string]func(*s3store.Config){
		"http":     func(c *s3store.Config) { c.Endpoint = "http://localhost" },
		"userinfo": func(c *s3store.Config) { c.Endpoint = "https://user@localhost" },
		"host":     func(c *s3store.Config) { c.Endpoint = "https://localhost:0" },
		"path":     func(c *s3store.Config) { c.Endpoint += "/bucket" },
		"query":    func(c *s3store.Config) { c.Endpoint += "?key" },
		"fragment": func(c *s3store.Config) { c.Endpoint += "#fragment" },
		"region":   func(c *s3store.Config) { c.Region = "" },
		"bucket":   func(c *s3store.Config) { c.Bucket = "bad/path" },
		"CA":       func(c *s3store.Config) { c.CAFile = c.AccessKeyIDFile },
		"access":   func(c *s3store.Config) { c.AccessKeyIDFile = c.CAFile },
		"secret":   func(c *s3store.Config) { c.SecretAccessKeyFile = "" },
		"timeout":  func(c *s3store.Config) { c.RequestTimeoutMillis = 0 },
		"overflow": func(c *s3store.Config) { c.RequestTimeoutMillis = math.MaxInt64 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := cfg
			change(&bad)
			if store, err := s3store.New(bad); store != nil || !errors.Is(err, s3store.ErrConfig) {
				t.Fatalf("invalid config: store=%v, err=%v", store, err)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatal("New contacted storage")
	}
}
