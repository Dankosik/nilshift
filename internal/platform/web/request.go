package web

import (
	"cmp"
	"context"
	"net/http"
	"net/url"
	"slices"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"example.com/backend/internal/platform/telemetry/correlation"
)

type requestKey struct{}

type requestState struct {
	original, routed *http.Request
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.otel == nil {
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Del("Tracestate")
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
	ctx := context.WithValue(r.Context(), requestKey{}, &requestState{original: r})
	s.otel.ServeHTTP(w, obsReq.WithContext(ctx))
}

func (s *Server) handle(w http.ResponseWriter, obsReq *http.Request) {
	start := time.Now()
	ctx := obsReq.Context()
	state, _ := ctx.Value(requestKey{}).(*requestState)
	orig := state.original
	live := !s.withoutProbes && isExactProbe(orig, "/livez")
	ready := !s.withoutProbes && isExactProbe(orig, "/readyz")
	if !live && !ready {
		timeout := timeouts(s.config).request
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > timeout {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}
	}
	r := orig.WithContext(ctx)
	labeler, _ := otelhttp.LabelerFromContext(ctx)
	rw := &response{
		ResponseWriter: w,
		outerEncoding:  slices.Clone(w.Header().Values("Content-Encoding")),
		labeler:        labeler,
		traceparent:    correlation.Traceparent(ctx),
		unreadBody:     hasHTTP1Body(r),
	}
	defer func() {
		failure := recover()
		routed := cmp.Or(state.routed, r)
		obsReq.Pattern = routed.Pattern
		if rw.finish(obsReq, start, ctx.Err(), failure) {
			if routed.MultipartForm != nil && routed.MultipartForm != orig.MultipartForm {
				_ = routed.MultipartForm.RemoveAll()
			}
			panic(http.ErrAbortHandler)
		}
		orig.MultipartForm = routed.MultipartForm
	}()

	if live {
		r.Pattern = "/livez"
		rw.WriteHeader(http.StatusOK)
		return
	}
	if ready {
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
	if ready {
		s.serveReady(ctx, rw)
		return
	}
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = http.MaxBytesReader(rw, r.Body, s.config.MaxBytes)
	}
	s.handler.ServeHTTP(rw, r)
}

func (s *Server) serveReady(parent context.Context, w http.ResponseWriter) {
	ctx, cancel := context.WithTimeout(parent, 250*time.Millisecond)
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

func isExactProbe(r *http.Request, target string) bool {
	return r.Method == http.MethodGet && r.URL.Path == target && r.URL.EscapedPath() == target
}

func hasHTTP1Body(r *http.Request) bool {
	return r.ProtoMajor == 1 && r.ContentLength != 0
}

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
