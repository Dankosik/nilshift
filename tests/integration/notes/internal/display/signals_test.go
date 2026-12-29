package display_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/redis"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/valkeyview"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/notes/internal/display"
)

func TestDisplayCacheFailureSignals(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	spans := oteltest.RecordSpans(t)
	oteltest.IsolateGlobals(t)
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(correlation.NewLogger(&logs))

	cfg, err := service.Load[service.LocalConfig]("../../cmd/display/display.yaml")
	if err != nil {
		t.Fatal(err)
	}

	pass := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(pass, []byte("private-password-marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		cache, err := valkeyview.Attach(life, &redis.Config{Address: "127.0.0.1:1", CAFile: "system", PasswordFile: pass, User: "notes_display", MaxConns: 1})
		if err != nil {
			return err
		}
		return display.Mount(life, mux, cfg.MaxBytes, cache)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resources.Close(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	server, err := web.New(web.LocalServer(cfg), mux)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/notes/display", strings.NewReader(`{"id":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer private-token-marker")
	resp := httptest.NewRecorder()
	server.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK || resp.Body.String() != `{"title":"local","revision":1}` {
		t.Fatal("cache failure changed display response")
	}
	metrics := oteltest.CollectMetrics(t, reader)
	ended := spans.Ended()
	if len(ended) == 0 {
		t.Fatal("missing HTTP span")
	}
	if !strings.Contains(logs.String(), `"command":"get"`) || !strings.Contains(logs.String(), `"outcome":"error"`) {
		t.Fatal("missing classified cache failure")
	}
	for _, span := range ended {
		signals := fmt.Sprint(metrics, logs.String(), span.Name(), span.Attributes(), span.Events(), span.Status())
		for _, marker := range []string{"private-", "684731925", "978243561", "local:notes:"} {
			if strings.Contains(signals, marker) {
				t.Fatal("private cache or request data in telemetry")
			}
		}
	}
	points := oteltest.HistogramPoints(t, metrics, "valkey_command_duration_seconds")
	want := attribute.NewSet(attribute.String("cache.command", "get"), attribute.String("cache.outcome", "error"))
	if len(points) != 1 || points[0].Count != 1 || !points[0].Attributes.Equals(&want) {
		t.Error("expected one failed GET and no SET")
	}
}
