package notes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
)

func TestPreviewCacheFailureSignals(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	spans := oteltest.RecordSpans(t)
	oteltest.IsolateGlobals(t)
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))

	cfg, err := service.Load[Config]("../../etc/notes.yaml")
	if err != nil {
		t.Fatal(err)
	}
	client, hook := newHookedRedis(t)
	hook.getErr = errors.New("private-driver-marker")
	view := NewPreview(Notes{SpaceID: 684731925}, client)
	view.load = func(context.Context, int64) (Note, error) {
		return Note{Title: "private-title-marker", Revision: 1}, nil
	}
	s := ServiceContext{Config: cfg, Preview: view, allowed: func() bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/notes/display", s.display)
	server, err := web.New(cfg.Server(), mux, web.WithNoStore())
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/notes/display", strings.NewReader(`{"id":978243561}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer private-token-marker")
	resp := httptest.NewRecorder()
	server.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "private-title-marker") {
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
	points := oteltest.HistogramPoints(t, metrics, "notes_cache_command_duration_seconds")
	want := attribute.NewSet(attribute.String("cache.command", "get"), attribute.String("cache.outcome", "error"))
	if len(points) != 1 || points[0].Count != 1 || !points[0].Attributes.Equals(&want) {
		t.Error("expected one failed GET and no SET")
	}
}

func TestPreviewCanceledSubscribers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		view := NewPreview(Notes{SpaceID: 1}, nil)
		release := make(chan struct{})
		view.load = func(context.Context, int64) (Note, error) {
			<-release
			return Note{Title: "local", Revision: 1}, nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := view.Show(ctx, 1, func() bool { return true })
				done <- err
			}()
		}
		synctest.Wait()
		cancel()
		for range 2 {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("reader returned %v", err)
			}
		}
		pending := oteltest.CollectMetrics(t, reader)
		close(release)
		synctest.Wait()
		finished := oteltest.CollectMetrics(t, reader)
		if _, ok := finished["notes_cache_command_duration_seconds"]; ok {
			t.Error("disabled cache counted commands")
		}
		events := map[string]int64{}
		for _, point := range oteltest.IntSumPoints(t, finished, "notes_display_events_total") {
			event, _ := point.Attributes.Value("display.event")
			events[event.AsString()] = point.Value
		}
		if !maps.Equal(events, map[string]int64{"reader": 2, "disabled": 2, "load": 1, "source": 1, "canceled": 2}) {
			t.Errorf("display events = %v", events)
		}
		checkDisplayWork(t, pending, 2, 1)
		checkDisplayWork(t, finished, 0, 0)
	})
}

func checkDisplayWork(t *testing.T, metrics map[string]metricdata.Metrics, subscriptions, loads int64) {
	t.Helper()
	got := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, metrics, "notes_display_active") {
		work, _ := point.Attributes.Value("display.work")
		got[work.AsString()] = point.Value
	}
	if !maps.Equal(got, map[string]int64{"subscription": subscriptions, "load": loads}) {
		t.Errorf("active display work = %v, want %d subscriptions and %d loads", got, subscriptions, loads)
	}
}
