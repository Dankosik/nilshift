package display

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/redis/go-redis/v9"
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

	cfg, err := service.Load[service.LocalConfig]("../../cmd/display/display.yaml")
	if err != nil {
		t.Fatal(err)
	}
	client, hook := newHookedRedis(t)
	hook.getErr = errors.New("private-driver-marker")
	mux := http.NewServeMux()
	view := Mount(mux, cfg.MaxBytes, client, nil)
	view.load = func(context.Context, int64) (Note, error) {
		return Note{Title: "private-title-marker", Revision: 1}, nil
	}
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

func TestCacheWarningCauses(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	for _, tc := range []struct {
		err     error
		outcome string
		cause   string
	}{
		{context.DeadlineExceeded, "timeout", "deadline"},
		{redis.ErrPoolTimeout, "timeout", "pool_timeout"},
		{os.ErrDeadlineExceeded, "timeout", "net_timeout"},
		{errors.New("NOPERM private-marker"), "denied", "permission"},
		{errors.New("WRONGPASS private-marker"), "denied", "authentication"},
		{errors.New("private-marker"), "error", ""},
	} {
		t.Run(strings.TrimSuffix(tc.outcome+"/"+tc.cause, "/"), func(t *testing.T) {
			logs.Reset()
			client, hook := newHookedRedis(t)
			hook.getErr = tc.err
			view := Source{}.Preview(client, nil)
			if note, err := view.Show(t.Context(), 1, func() bool { return true }); err != nil || note.Title != "local" {
				t.Fatalf("cache failure changed display: note=%+v err=%v", note, err)
			}
			var event map[string]any
			if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
				t.Fatalf("expected one warning: %v", err)
			}
			if event["level"] != "WARN" || event["msg"] != "notes cache" || event["command"] != "get" ||
				event["outcome"] != tc.outcome || strings.Contains(logs.String(), "private-marker") {
				t.Fatalf("unexpected cache warning: %s", logs.String())
			}
			if cause, present := event["cause"]; present != (tc.cause != "") || (present && cause != tc.cause) {
				t.Fatalf("cause = %v, want %q", cause, tc.cause)
			}
		})
	}
}

func TestPreviewCanceledSubscribers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := oteltest.RecordMetrics(t)
		view := Source{}.Preview(nil, nil)
		release := make(chan struct{})
		load := view.load
		view.load = func(ctx context.Context, id int64) (Note, error) {
			<-release
			return load(ctx, id)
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
		events := displayCounts(t, finished)
		if !maps.Equal(events, map[string]int64{"reader": 2, "disabled": 2, "load": 1, "source": 1, "canceled": 2}) {
			t.Errorf("display events = %v", events)
		}
		checkDisplayWork(t, pending, 2, 1)
		checkDisplayWork(t, finished, 0, 0)
	})
}

func displayCounts(t *testing.T, metrics map[string]metricdata.Metrics) map[string]int64 {
	t.Helper()
	events := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, metrics, "notes_display_events_total") {
		event, _ := point.Attributes.Value("display.event")
		events[event.AsString()] = point.Value
	}
	return events
}

func checkDisplayWork(t *testing.T, metrics map[string]metricdata.Metrics, subscriptions, loads int64) {
	t.Helper()
	got := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, metrics, "notes_display_active") {
		work, _ := point.Attributes.Value("display.work")
		got[work.AsString()] = point.Value
	}
	if !maps.Equal(got, map[string]int64{"participant": subscriptions, "load": loads}) {
		t.Errorf("active display work = %v, want %d subscriptions and %d loads", got, subscriptions, loads)
	}
}
