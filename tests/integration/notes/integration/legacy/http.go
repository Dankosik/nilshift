//go:build integration

package legacy

import (
	"errors"
	"math"
	"net/http"

	"example.com/backend/internal/platform/cache/sharedread"
	"example.com/backend/internal/platform/service/strict"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/integration/notes/internal/display"
	"example.com/backend/tests/integration/notes/internal/notes"
	"example.com/backend/tests/integration/notes/internal/title"
)

func decode[T any](s *ServiceContext, w http.ResponseWriter, r *http.Request) (T, bool) {
	if !s.allowed() {
		web.Problem(w, http.StatusForbidden)
		var zero T
		return zero, false
	}
	return web.Decode[T](w, r, s.Config.MaxBytes)
}

func (s *ServiceContext) readID(w http.ResponseWriter, r *http.Request) int64 {
	type request struct {
		ID int64 `json:"id"`
	}
	req, ok := decode[request](s, w, r)
	if !ok {
		return 0
	}
	if req.ID < 1 {
		web.Problem(w, http.StatusBadRequest)
		return 0
	}
	return req.ID
}

func (s *ServiceContext) get(w http.ResponseWriter, r *http.Request) {
	id := s.readID(w, r)
	if id == 0 {
		return
	}
	n, err := s.Notes.Get(r.Context(), s.identity(), id)
	if err != nil {
		notes.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, n)
}

func (s *ServiceContext) display(w http.ResponseWriter, r *http.Request) {
	id := s.readID(w, r)
	if id == 0 {
		return
	}
	n, err := s.Display.Get(r.Context(), id)
	switch {
	case errors.Is(err, display.ErrPermission):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, sharedread.ErrUnavailable):
		web.Problem(w, http.StatusServiceUnavailable)
	case err != nil:
		notes.Problem(r.Context(), w, err)
	default:
		web.JSON(w, http.StatusOK, n)
	}
}

func (s *ServiceContext) rename(w http.ResponseWriter, r *http.Request) {
	type request struct {
		ID       int64  `json:"id"`
		Expected int64  `json:"expected"`
		Title    string `json:"title"`
		Op       string `json:"op"`
	}
	req, ok := decode[request](s, w, r)
	if !ok {
		return
	}
	op, ok := strict.ParseUUID(req.Op)
	if req.ID < 1 || req.Expected < 1 || req.Expected == math.MaxInt64 || !title.Valid(req.Title) || !ok {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	result, err := s.Notes.Rename(r.Context(), s.identity(), op, notes.Edit{ID: req.ID, Expected: req.Expected, Title: req.Title})
	if (err == nil && !result.Changed || errors.Is(err, notes.ErrPayloadMismatch)) && !s.allowed() {
		web.Problem(w, http.StatusForbidden)
		return
	}
	if err != nil {
		notes.Problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, struct {
		Revision int64 `json:"revision"`
	}{Revision: result.Revision})
}
