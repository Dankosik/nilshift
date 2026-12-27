//go:build integration

package integration_test

import (
	"net/http"
	"os"
	"testing"

	"example.com/backend/tests/fixtures/seaweed"
)

func (s *site) storage(t *testing.T, bucket *seaweed.Server, after func(*http.Response) error) *seaweed.Proxy {
	t.Helper()
	proxy := bucket.Proxy(t, after)
	s.useStorage(t, bucket, proxy)
	return proxy
}

func (s *site) useStorage(t *testing.T, bucket *seaweed.Server, proxy *seaweed.Proxy) {
	t.Helper()
	cfg := &s.config.S3
	cfg.Endpoint, cfg.CAFile = proxy.Endpoint, proxy.CAFile
	check(t, os.WriteFile(cfg.AccessKeyIDFile, []byte(bucket.API.AccessKeyID), 0o600))
	check(t, os.WriteFile(cfg.SecretAccessKeyFile, []byte(bucket.API.SecretAccessKey), 0o600))
}

func (r *replica) put(t *testing.T, id, body string) *http.Request {
	t.Helper()
	req := r.request(t, "author", http.MethodPut, "/v1/uploads/"+id+"/content", body)
	req.Header.Set("Content-Type", "application/octet-stream")
	return req
}

func (r *replica) upload(t *testing.T) string {
	t.Helper()
	id := r.reserve(t)
	r.send(t, r.put(t, id, "abc"), 204, "")
	return id
}
