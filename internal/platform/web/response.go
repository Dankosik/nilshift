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

func (w *response) restoreEncoding() {
	h := w.Header()
	h.Del("Content-Encoding")
	for _, encoding := range w.outerEncoding {
		h.Add("Content-Encoding", encoding)
	}
}

func isInterimStatus(status int) bool {
	return status < http.StatusOK && status != http.StatusSwitchingProtocols
}

func (w *response) rewritePlainHTTPError(status int) {
	w.restoreEncoding()
	w.Header().Del("X-Content-Type-Options")
	Problem(w, status)
	w.discardBody = true
}

func sanitizeErrorHeaders(h http.Header, status int) {
	if status < http.StatusBadRequest {
		return
	}
	if status != http.StatusMethodNotAllowed {
		h.Del("Allow")
	}
	if status != http.StatusUnauthorized {
		h.Del("WWW-Authenticate")
	}
}

func (w *response) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	if isInterimStatus(status) {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if isPlainHTTPError(status, w.Header()) {
		w.rewritePlainHTTPError(status)
		return
	}
	sanitizeErrorHeaders(w.Header(), status)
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

func (w *response) finalize(interrupted error, panicked bool) (abort bool) {
	if w.status != 0 {
		return panicked
	}
	switch {
	case panicked:
		internalProblem(w)
	case interrupted != nil:
		interruptedRequest(w, interrupted)
	default:
		w.WriteHeader(http.StatusOK)
	}
	return false
}

func isConnectSlashRedirect(method string, status int, pattern string) bool {
	return method == http.MethodConnect && status == http.StatusTemporaryRedirect &&
		strings.HasPrefix(pattern, "/") && strings.HasSuffix(pattern, "/")
}

func observedRoute(pattern string) string {
	if idx := strings.IndexByte(pattern, '/'); idx >= 0 {
		return pattern[idx:]
	}
	return "unmatched"
}

func (w *response) recordObservation(obsReq *http.Request, elapsed time.Duration, interrupted error, panicked, abort bool) {
	ctx := obsReq.Context()
	span := trace.SpanFromContext(ctx)
	if isConnectSlashRedirect(obsReq.Method, w.status, obsReq.Pattern) {
		obsReq.Pattern = ""
	}
	route := observedRoute(obsReq.Pattern)
	errorType := w.code
	if abort && panicked {
		span.SetStatus(codes.Error, "panic")
		span.AddEvent("panic")
		errorType = cmp.Or(errorType, "panic")
	}
	if errorType != "" {
		attr := semconv.ErrorTypeKey.String(errorType)
		span.SetAttributes(attr)
		labeler, _ := otelhttp.LabelerFromContext(ctx)
		labeler.Add(attr)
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
