package web

import (
	"context"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"time"

	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
)

// APIHandler wraps next for hosting inside an existing external HTTP server
// (outside web.Server). It enforces Cache-Control: no-store, rewrites plain
// 404/405 responses to application/problem+json, closes keep-alive on unread
// HTTP/1.x bodies, recovers pre-header panics as 500 problem JSON, converts
// post-header panics to http.ErrAbortHandler while cleaning up newly parsed
// multipart temp files, and logs response failures. Returns configerr.ErrAssembly
// when next is nil.
func APIHandler(next http.Handler) (http.Handler, error) {
	if MissingHandler(next) {
		return nil, configerr.ErrAssembly
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := newResponse(w, r)
		ctx, originalForm := r.Context(), r.MultipartForm
		defer func() {
			panicked, explicitAbort := classifyPanic(recover())
			abort := explicitAbort || rw.finalize(ctx.Err(), panicked)
			if panicked || rw.writeFailed {
				slog.ErrorContext(ctx, "HTTP response failed", "panic", panicked, "write_failed", rw.writeFailed)
			}
			if abort {
				discardMultipart(r.MultipartForm, originalForm)
				panic(http.ErrAbortHandler)
			}
		}()
		next.ServeHTTP(rw, r)
	}), nil
}

func classifyPanic(failure any) (panicked, explicitAbort bool) {
	explicitAbort = failure == http.ErrAbortHandler //nolint:errorlint // net/http recognizes only the exact panic sentinel.
	return failure != nil && !explicitAbort, explicitAbort
}

func newResponse(w http.ResponseWriter, r *http.Request) *response {
	return &response{
		ResponseWriter: w,
		outerEncoding:  slices.Clone(w.Header().Values("Content-Encoding")),
		unreadBody:     r != nil && hasHTTP1Body(r),
	}
}

type requestKey struct{}

type requestState struct {
	original, routed *http.Request
	abort            bool
}

type probeKind uint8

const (
	probeNone probeKind = iota
	probeLive
	probeReady
)

// ServeHTTP handles a single HTTP request through otelhttp instrumentation,
// /livez and /readyz probe routing, concurrency admission, drain rejection,
// per-request deadline clamping, MaxBytesReader enforcement, and panic recovery.
// Responds with 500 problem JSON if s is nil or uninitialized.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.otel == nil {
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Del("Tracestate")
	state := &requestState{original: r}
	ctx := context.WithValue(r.Context(), requestKey{}, state)
	s.otel.ServeHTTP(w, observationRequest(ctx, r))
	if state.abort {
		panic(http.ErrAbortHandler)
	}
}

func observationRequest(ctx context.Context, r *http.Request) *http.Request {
	obsReq := &http.Request{
		Method:     standardHTTPMethod(r.Method),
		Proto:      r.Proto,
		ProtoMajor: r.ProtoMajor,
		ProtoMinor: r.ProtoMinor,
		TLS:        r.TLS,
		URL:        &url.URL{},
		Body:       http.NoBody,
	}
	if tp := r.Header.Get("Traceparent"); tp != "" {
		obsReq.Header = http.Header{"Traceparent": {tp}}
	}
	return obsReq.WithContext(ctx)
}

func (s *Server) handle(w http.ResponseWriter, obsReq *http.Request) {
	start := time.Now()
	ctx := obsReq.Context()
	state, _ := ctx.Value(requestKey{}).(*requestState)
	probe := s.classifyProbe(state.original)
	if probe == probeNone {
		timeout := timeouts(s.config).request
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > timeout {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}
	r := state.original.WithContext(ctx)
	state.routed = r
	rw := newResponse(w, r)
	rw.traceparent = correlation.Traceparent(ctx)
	defer func() {
		panicked, explicitAbort := classifyPanic(recover())
		obsReq.Pattern = state.routed.Pattern
		interrupted := ctx.Err()
		state.abort = explicitAbort || rw.finalize(interrupted, panicked)
		rw.recordObservation(obsReq, time.Since(start), interrupted, panicked, state.abort)
		state.finishMultipart()
		if explicitAbort {
			panic(http.ErrAbortHandler)
		}
	}()

	if probe == probeLive {
		r.Pattern = "/livez"
		rw.WriteHeader(http.StatusOK)
		return
	}
	if probe == probeReady {
		r.Pattern = "/readyz"
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		Problem(rw, http.StatusServiceUnavailable)
		return
	}
	if s.isDraining() {
		Problem(rw, http.StatusServiceUnavailable)
		return
	}
	if probe == probeReady {
		s.serveReady(ctx, rw)
		return
	}
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = http.MaxBytesReader(rw, r.Body, s.config.MaxBytes)
	}
	s.handler.ServeHTTP(rw, r)
}

func (state *requestState) finishMultipart() {
	form := state.routed.MultipartForm
	if !state.abort {
		state.original.MultipartForm = form
		return
	}
	discardMultipart(form, state.original.MultipartForm)
}

func discardMultipart(form, original *multipart.Form) {
	if form != nil && form != original {
		_ = form.RemoveAll()
	}
}

func (s *Server) serveReady(parent context.Context, w http.ResponseWriter) {
	ctx, cancel := context.WithTimeout(parent, readinessTimeout)
	defer cancel()
	for _, check := range s.ready {
		if !check(ctx) || ctx.Err() != nil {
			Problem(w, http.StatusServiceUnavailable)
			return
		}
	}
	if ctx.Err() != nil || s.isDraining() {
		Problem(w, http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) classifyProbe(r *http.Request) probeKind {
	if s.withoutProbes || r.Method != http.MethodGet {
		return probeNone
	}
	var probe probeKind
	switch r.URL.Path {
	case "/livez":
		probe = probeLive
	case "/readyz":
		probe = probeReady
	default:
		return probeNone
	}
	if r.URL.EscapedPath() != r.URL.Path {
		return probeNone
	}
	return probe
}

func hasHTTP1Body(r *http.Request) bool {
	return r.ProtoMajor == 1 && r.ContentLength != 0
}

// CloseUnread marks an HTTP/1.x response with "Connection: close" when r
// carries a non-zero request body so unread payload bytes do not contaminate
// connection reuse.
func CloseUnread(w http.ResponseWriter, r *http.Request) {
	if hasHTTP1Body(r) {
		w.Header().Set("Connection", "close")
	}
}

func (s *Server) isDraining() bool {
	ctxPtr := s.serveCtx.Load()
	return ctxPtr != nil && (*ctxPtr).Err() != nil
}

func standardHTTPMethod(method string) string {
	switch method {
	case http.MethodConnect, http.MethodDelete, http.MethodGet, http.MethodHead,
		http.MethodOptions, http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodTrace:
		return method
	default:
		return ""
	}
}
