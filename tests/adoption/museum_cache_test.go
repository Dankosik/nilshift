//go:build integration

package adoption_test

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	goredis "github.com/redis/go-redis/v9"

	"example.com/backend/internal/platform/cache/redis"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func (m *museumLab) cachedDisplay(t *testing.T) {
	ctx := t.Context()
	password := probe.Password()
	probe.IssueTLS(t, m.bin, "valkey")
	write(t, m.bin+"/cache-key", password)
	acl := probe.DisplayACL(map[string][]byte{"museum": password})
	write(t, m.bin+"/valkey/users.acl", []byte(acl+fmt.Sprintf("user blocked_display on #%x ~local:museum:display:* -@all +set\n", sha256.Sum256(password))))
	cache := redis.Config{Address: freeLoopbackAddr(t), User: "museum_display", PasswordFile: m.bin + "/cache-key", CAFile: m.bin + "/valkey/ca.crt", MaxConns: 2}
	cfg := m.readerConfig(t)
	var exported atomic.Bool
	collector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		exported.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	collector.StartTLS()
	ca := m.bin + "/collector.pem"
	write(t, ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: collector.Certificate().Raw}))
	cfg["Telemetry"] = telemetry.Config{Enabled: true, Endpoint: collector.Listener.Addr().String(), CAFile: ca, SampleRatio: 1}
	missing := cache
	missing.PasswordFile = m.bin + "/missing-cache-key"
	cfg["Cache"] = missing
	bad := startHostProc(t, hostProcConfig{dir: m.dir}, m.bin+"/cached", "-f", m.configFile(t, cfg))
	startup, cancel := context.WithTimeout(ctx, 8*time.Second)
	err := bad.WaitContext(startup)
	cancel()
	if err == nil || !strings.Contains(bad.Output(), "component=redis field=PasswordFile") || exported.Load() {
		t.Fatalf("invalid cache must stop startup before telemetry export: %v, exported=%t, %s", err, exported.Load(), bad.Output())
	}
	t.Cleanup(func() {
		if !exported.Load() {
			t.Error("valid cache configuration never exported telemetry")
		}
	})
	cfg["Cache"] = cache
	base := m.serve(t, "cached", cfg)
	url := base + cardPath
	m.expect(t, m.send(ctx, url, "", "", ""), 200, "")
	m.expect(t, m.send(ctx, base+"/readyz", "", "", ""), 200, "")
	m.startCache(t, cache.Address)
	client, err := redis.NewClient(cache)
	check(t, err)
	defer func() { check(t, client.Close()) }()
	key := "local:museum:display:primary:" + museumHistory + ":public:v1:" + museumID + ":" + exhibitID + ":en"
	_, err = backoff.Retry(ctx, func() (string, error) {
		val, err := client.Get(ctx, key).Result()
		if errors.Is(err, goredis.Nil) {
			return "", nil
		}
		if err == nil {
			t.Fatal("expected a cold display before the first fill")
		}
		return val, err
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(8*time.Second))
	check(t, err)

	cache.User = "blocked_display"
	blocked := m.readerConfig(t)
	blocked["Cache"] = cache
	fallback := m.serve(t, "cached", blocked)
	m.expect(t, m.send(ctx, fallback+cardPath, "", "", ""), 200, "")
	if err := client.Get(ctx, key).Err(); !errors.Is(err, goredis.Nil) {
		t.Fatalf("GET refusal filled a copy: %v", err)
	}

	m.exec(t, "SELECT pg_advisory_lock(332)")
	old := m.async(ctx, url)
	pgtest.AwaitSQL(t, m.admin, 3*time.Second, 5*time.Millisecond, `SELECT count(*)=1 FROM pg_stat_activity WHERE usename='museum_reader' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`)
	m.expect(t, m.send(ctx, m.first+renamePath, m.token, uuid.NewV7().String(), `{"revision":4,"title":"Silver"}`), 200, "")
	m.exec(t, "SELECT pg_advisory_unlock(332)")
	m.expect(t, <-old, 200, "")
	value, err := client.Get(ctx, key).Result()
	check(t, err)
	if !strings.Contains(value, "Gold") {
		t.Fatal("missing late cache fill")
	}
	stale := m.send(ctx, url, "", "", "")
	m.expect(t, stale, 200, "")
	direct := m.send(ctx, m.first+reviewPath, m.token, "", "")
	m.expect(t, direct, 200, "")
	if string(stale.Body) != `{"title":"Gold"}` || !strings.Contains(string(direct.Body), "Silver") {
		t.Fatalf("display %s vs primary %s", stale.Body, direct.Body)
	}
	m.exec(t, "UPDATE app.exhibitions SET published=false")
	m.expect(t, m.send(ctx, url, "", "", ""), 404, "not_found")
	m.exec(t, "UPDATE app.exhibitions SET published=true")
	cfg["ListenOn"] = freeLoopbackAddr(t)
	cfg["History"] = uuid.NewV7().String()
	fresh := m.send(ctx, m.serve(t, "cached", cfg)+cardPath, "", "", "")
	m.expect(t, fresh, 200, "")
	if string(fresh.Body) != `{"title":"Silver"}` {
		t.Fatalf("new source history: %s", fresh.Body)
	}
}
