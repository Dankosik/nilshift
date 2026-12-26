package web

import (
	"errors"
	"io"
	"net/http"
	"os"

	"example.com/backend/internal/platform/service/strict"
)

func ReadBinary(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	values := r.Header.Values("Content-Type")
	binary := len(values) == 1 && strict.EqualFoldASCII(values[0], "application/octet-stream") &&
		len(r.Header.Values("Content-Encoding")) == 0
	return readBody(w, r, limit, binary)
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64, supported bool) ([]byte, bool) {
	reject := func(status int) ([]byte, bool) {
		Problem(w, status)
		return nil, false
	}
	switch {
	case limit <= 0:
		return reject(http.StatusInternalServerError)
	case !supported:
		return reject(http.StatusUnsupportedMediaType)
	case r.ContentLength > limit:
		return reject(http.StatusRequestEntityTooLarge)
	case r.Context().Err() != nil:
		clear(w.Header())
		return reject(http.StatusInternalServerError)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err == nil {
		if rw := observedResponse(w); rw != nil {
			rw.unreadBody = false
		}
		if r.Context().Err() == nil {
			return body, true
		}
	}
	_, tooLarge := errors.AsType[*http.MaxBytesError](err)
	switch {
	case tooLarge:
		return reject(http.StatusRequestEntityTooLarge)
	case errors.Is(err, os.ErrDeadlineExceeded):
		return reject(http.StatusRequestTimeout)
	case r.Context().Err() != nil:
		clear(w.Header())
		return reject(http.StatusInternalServerError)
	default:
		return reject(http.StatusBadRequest)
	}
}
