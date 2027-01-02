package app

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"example.com/backend/internal/platform/files/fileflow"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/attachments/internal/api"
)

func TestUploadProblemsReachClientAndTelemetry(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want api.Problem
	}{
		{errUploadExpired, api.Problem{Status: 410, Code: "upload_expired", Title: "Upload expired"}},
		{fileflow.ErrContentMismatch, api.Problem{Status: 422, Code: "content_mismatch", Title: "Content does not match the upload"}},
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), api.Problem{Status: 500, Code: "outcome_unknown", Title: "Retry only the original request with the same operation key"}},
	} {
		t.Run(tc.want.Code, func(t *testing.T) {
			var logs bytes.Buffer
			prev := slog.Default()
			slog.SetDefault(correlation.NewLogger(&logs))
			t.Cleanup(func() { slog.SetDefault(prev) })
			spans := oteltest.RecordSpans(t)
			reader := oteltest.RecordMetrics(t)
			mux := http.NewServeMux()
			mux.HandleFunc("POST /uploads/{id}", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", "/stale")
				fileProblem(r.Context(), w, tc.err)
			})
			cfg := service.LocalConfig{Profile: "local", ListenOn: "127.0.0.1:8080", TimeoutMillis: 1000, MaxBytes: 256, MaxConcurrent: 1}
			server, err := web.New(cfg.Server(), mux)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			server.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/uploads/private", http.NoBody))
			var got api.Problem
			h := w.Result().Header
			if w.Code != int(tc.want.Status) || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" ||
				h.Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &got, json.RejectUnknownMembers(true)) != nil || got != tc.want {
				t.Errorf("unexpected response %d %v %s", w.Code, h, w.Body)
			}
			var entry struct {
				Code   string `json:"code"`
				Status int    `json:"status"`
			}
			if json.Unmarshal(logs.Bytes(), &entry) != nil || entry.Code != tc.want.Code || entry.Status != w.Code {
				t.Errorf("unexpected access log %s", &logs)
			}
			want := attribute.String("error.type", tc.want.Code)
			if ended := spans.Ended(); len(ended) != 1 || !slices.Contains(ended[0].Attributes(), want) {
				t.Errorf("missing %v in spans %v", want, ended)
			}
			points := oteltest.HistogramPoints(t, oteltest.CollectMetrics(t, reader), "http.server.request.duration")
			if len(points) != 1 || points[0].Count != 1 || !slices.Contains(points[0].Attributes.ToSlice(), want) {
				t.Errorf("expected one request with %v, got %v", want, points)
			}
		})
	}
}
