package web

import (
	"cmp"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

type response struct {
	http.ResponseWriter
	outerEncoding []string
	labeler       *otelhttp.Labeler
	status        int
	code          string
	traceparent   string
	unreadBody    bool
	writeFailed   bool
	discardBody   bool
}

func (w *response) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func observedResponse(w http.ResponseWriter) *response {
	for {
		switch v := w.(type) {
		case *response:
			return v
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return nil
		}
	}
}

func (w *response) setErrorCode(code string) {
	if w.status != 0 || w.code != "" || code == "" {
		return
	}
	w.code = code
	if w.labeler != nil {
		w.labeler.Add(semconv.ErrorTypeKey.String(code))
	}
}

func (w *response) prepareFinal() {
	if w.traceparent != "" && w.Header().Get("Traceparent") == "" {
		w.Header().Set("Traceparent", w.traceparent)
	}
	w.Header().Set("Cache-Control", "no-store")
	if w.unreadBody {
		w.Header().Set("Connection", "close")
	}
}

func isPlainHTTPError(status int, h http.Header) bool {
	return (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) &&
		h.Get("Content-Type") == "text/plain; charset=utf-8" &&
		h.Get("X-Content-Type-Options") == "nosniff"
}

func (w *response) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if status < http.StatusOK && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if isPlainHTTPError(status, w.Header()) {
		w.Header().Del("Content-Encoding")
		for _, encoding := range w.outerEncoding {
			w.Header().Add("Content-Encoding", encoding)
		}
		w.Header().Del("X-Content-Type-Options")
		Problem(w, status)
		w.discardBody = true
		return
	}
	if status >= 400 && status != http.StatusMethodNotAllowed {
		w.Header().Del("Allow")
	}
	if status >= 400 && status != http.StatusUnauthorized {
		w.Header().Del("WWW-Authenticate")
	}
	w.prepareFinal()
	w.ResponseWriter.WriteHeader(status)
	w.status = status
}

func (w *response) Write(body []byte) (int, error) {
	if w.discardBody {
		return len(body), nil
	}
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(body)
	if err != nil || n != len(body) {
		w.writeFailed = true
	}
	return n, err
}

func (w *response) FlushError() error {
	if !supportsFlush(w.ResponseWriter) {
		return http.ErrNotSupported
	}
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	err := http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		w.writeFailed = true
	}
	return err
}

func supportsFlush(w http.ResponseWriter) bool {
	for {
		switch v := w.(type) {
		case interface{ FlushError() error }, http.Flusher:
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = v.Unwrap()
		default:
			return false
		}
	}
}

func (w *response) finish(obsReq *http.Request, start time.Time, interrupted error, failure any) (abort bool) {
	explicitAbort := failure == http.ErrAbortHandler //nolint:errorlint // net/http recognizes only the exact panic sentinel.
	panicked := failure != nil && !explicitAbort
	abort = explicitAbort || panicked && w.status != 0
	if !abort && w.status == 0 {
		switch {
		case panicked:
			resetHeaders(w.Header())
			Problem(w, http.StatusInternalServerError)
		case interrupted != nil:
			interruptedRequest(w, interrupted)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}
	w.recordObservation(obsReq, time.Since(start), interrupted, panicked, abort)
	return abort
}

func (w *response) recordObservation(obsReq *http.Request, elapsed time.Duration, interrupted error, panicked, abort bool) {
	ctx := obsReq.Context()
	span := trace.SpanFromContext(ctx)
	if obsReq.Method == http.MethodConnect && w.status == http.StatusTemporaryRedirect &&
		strings.HasPrefix(obsReq.Pattern, "/") && strings.HasSuffix(obsReq.Pattern, "/") {
		obsReq.Pattern = ""
	}
	route := "unmatched"
	if idx := strings.IndexByte(obsReq.Pattern, '/'); idx >= 0 {
		route = obsReq.Pattern[idx:]
	}
	if w.code != "" {
		span.SetAttributes(semconv.ErrorTypeKey.String(w.code))
	}
	if abort && panicked {
		span.SetStatus(codes.Error, "panic")
	}

	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs,
		slog.String("method", cmp.Or(obsReq.Method, "_OTHER")),
		slog.String("route", route),
		slog.Int("status", w.status),
		slog.Duration("duration", elapsed),
		slog.Bool("panic", panicked),
		slog.Bool("write_failed", w.writeFailed),
	)
	if interrupted != nil && w.status != http.StatusRequestTimeout {
		attrs = append(attrs, slog.String("context", interrupted.Error()))
	}
	if w.code != "" {
		attrs = append(attrs, slog.String("code", w.code))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "http request", attrs...)
}
