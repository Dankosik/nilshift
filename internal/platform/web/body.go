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

func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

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
	reject := func(status int) ([]byte, bool) {
		Problem(w, status)
		return nil, false
	}
	rejectInterrupted := func() ([]byte, bool) {
		resetHeaders(w.Header())
		return reject(http.StatusInternalServerError)
	}
	switch {
	case limit <= 0:
		return reject(http.StatusInternalServerError)
	case !supported:
		return reject(http.StatusUnsupportedMediaType)
	case r.ContentLength > limit:
		return reject(http.StatusRequestEntityTooLarge)
	case r.Context().Err() != nil:
		return rejectInterrupted()
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		_, tooLarge := errors.AsType[*http.MaxBytesError](err)
		switch {
		case tooLarge:
			return reject(http.StatusRequestEntityTooLarge)
		case errors.Is(err, os.ErrDeadlineExceeded):
			return reject(http.StatusRequestTimeout)
		case r.Context().Err() != nil:
			transport, _ := r.Context().Value(transportContextKey{}).(context.Context)
			if errors.Is(err, io.ErrUnexpectedEOF) && int64(len(body)) < r.ContentLength &&
				r.Context().Err() == context.Canceled && transport != nil && transport.Err() == context.Canceled {
				resetHeaders(w.Header())
				return reject(http.StatusBadRequest)
			}
			return rejectInterrupted()
		default:
			return reject(http.StatusBadRequest)
		}
	}
	if rw := observedResponse(w); rw != nil {
		rw.unreadBody = false
	}
	if r.Context().Err() != nil {
		return rejectInterrupted()
	}
	return body, true
}

func RequirePathOnly(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return NoBody(w, r)
}

func RequireQuery(w http.ResponseWriter, r *http.Request, names ...string) bool {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(values) == 0 && (r.URL.RawQuery != "" || r.URL.ForceQuery) || len(r.Header.Values("Idempotency-Key")) != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	for name, entries := range values {
		if !slices.Contains(names, name) || len(entries) != 1 || entries[0] == "" {
			Problem(w, http.StatusBadRequest)
			return false
		}
	}
	return NoBody(w, r)
}
