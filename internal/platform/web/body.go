package web

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"

	"example.com/backend/internal/platform/service/strict"
)

// NoBody enforces that r carries no request body (r.ContentLength == 0).
// Otherwise it writes a 400 Bad Request problem response and returns false.
func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

// ReadBinary requires a single unencoded Content-Type of
// application/octet-stream (ASCII case-insensitive, no Content-Encoding) and
// reads at most limit bytes. On failure it writes the matching problem response
// (415, 413, 408, 499, 400, or 500) and returns nil, false.
func ReadBinary(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	value, ok := unencodedContentType(r.Header)
	return readBody(w, r, limit, ok && strict.EqualFoldASCII(value, "application/octet-stream"))
}

func unencodedContentType(header http.Header) (string, bool) {
	values := header.Values("Content-Type")
	if len(values) != 1 || len(header.Values("Content-Encoding")) != 0 {
		return "", false
	}
	return values[0], true
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64, supported bool) ([]byte, bool) {
	switch {
	case limit <= 0:
		Problem(w, http.StatusInternalServerError)
		return nil, false
	case !supported:
		Problem(w, http.StatusUnsupportedMediaType)
		return nil, false
	case r.ContentLength > limit:
		Problem(w, http.StatusRequestEntityTooLarge)
		return nil, false
	}
	if err := r.Context().Err(); err != nil {
		interruptedRequest(w, err)
		return nil, false
	}
	src := r.Body
	if src == nil {
		src = http.NoBody
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, src, limit))
	if err != nil {
		bodyReadError(w, r, int64(len(body)), err)
		return nil, false
	}
	if rw := observedResponse(w); rw != nil {
		rw.unreadBody = false
	}
	if err := r.Context().Err(); err != nil {
		interruptedRequest(w, err)
		return nil, false
	}
	return body, true
}

func isClientTruncatedUpload(r *http.Request, read int64, err, interrupted error) bool {
	if !errors.Is(interrupted, context.Canceled) || read >= r.ContentLength || !errors.Is(err, io.ErrUnexpectedEOF) {
		return false
	}
	transport, ok := r.Context().Value(transportContextKey{}).(context.Context)
	return ok && errors.Is(transport.Err(), context.Canceled)
}

func bodyReadError(w http.ResponseWriter, r *http.Request, read int64, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		Problem(w, http.StatusRequestEntityTooLarge)
		return
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		Problem(w, http.StatusRequestTimeout)
		return
	}
	if interrupted := r.Context().Err(); interrupted != nil {
		if !isClientTruncatedUpload(r, read, err, interrupted) {
			interruptedRequest(w, interrupted)
			return
		}
		resetHeaders(w)
	}
	Problem(w, http.StatusBadRequest)
}

// RequirePathOnly rejects any query string (including a trailing bare "?"),
// Idempotency-Key header, or request body, writing 400 Bad Request and
// returning false on violation.
func RequirePathOnly(w http.ResponseWriter, r *http.Request) bool {
	return RequireQuery(w, r)
}

// RequireQuery validates that r has no Idempotency-Key header, no request body,
// and at most one non-empty value for each allowed query parameter in names
// (rejecting unknown parameters, duplicates, empty values, or bare "?"). Writes
// 400 Bad Request and returns false on violation.
func RequireQuery(w http.ResponseWriter, r *http.Request, names ...string) bool {
	if len(r.Header.Values("Idempotency-Key")) != 0 || !validQuery(r.URL, names) {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return NoBody(w, r)
}

func validQuery(u *url.URL, names []string) bool {
	if u.RawQuery == "" {
		return !u.ForceQuery
	}
	if len(names) == 0 {
		return false
	}
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(values) == 0 {
		return false
	}
	for name, entries := range values {
		if !slices.Contains(names, name) || len(entries) != 1 || entries[0] == "" {
			return false
		}
	}
	return true
}
