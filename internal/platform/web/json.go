package web

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"reflect"
	"strings"
)

func JSON(w http.ResponseWriter, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		clear(w.Header())
		Problem(w, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func NoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 {
		Problem(w, http.StatusBadRequest)
		return false
	}
	return true
}

type validator interface {
	Validate() error
}

func Decode[T any](w http.ResponseWriter, r *http.Request, limit int64, dst *T) bool {
	if dst == nil || reflect.TypeFor[T]().Kind() != reflect.Struct {
		Problem(w, http.StatusInternalServerError)
		return false
	}
	body, ok := ReadJSONBody(w, r, limit)
	if !ok {
		return false
	}
	var fresh T
	if jsontext.Value(body).Kind() != jsontext.KindBeginObject || json.Unmarshal(body, &fresh, json.RejectUnknownMembers(true)) != nil {
		Problem(w, http.StatusBadRequest)
		return false
	}
	if v, ok := any(&fresh).(validator); ok && v.Validate() != nil {
		Problem(w, http.StatusBadRequest)
		return false
	}
	*dst = fresh
	return true
}

func ReadJSONBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	body, status := readBody(w, r, limit)
	if status != 0 {
		Problem(w, status)
		return nil, false
	}
	return body, true
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, int) {
	if limit <= 0 {
		return nil, http.StatusInternalServerError
	}
	if !jsonMediaType(r.Header) {
		return nil, http.StatusUnsupportedMediaType
	}
	if r.ContentLength > limit {
		return nil, http.StatusRequestEntityTooLarge
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return nil, http.StatusInternalServerError
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		switch {
		case isMaxBytesError(err):
			return nil, http.StatusRequestEntityTooLarge
		case errors.Is(err, os.ErrDeadlineExceeded):
			return nil, http.StatusRequestTimeout
		case r.Context().Err() != nil:
			clear(w.Header())
			return nil, http.StatusInternalServerError
		default:
			return nil, http.StatusBadRequest
		}
	}
	if rw := observedResponse(w); rw != nil {
		rw.unreadBody = false
	}
	if r.Context().Err() != nil {
		clear(w.Header())
		return nil, http.StatusInternalServerError
	}
	return body, 0
}

func isMaxBytesError(err error) bool {
	_, ok := errors.AsType[*http.MaxBytesError](err)
	return ok
}

func jsonMediaType(header http.Header) bool {
	values := header.Values("Content-Type")
	if len(values) != 1 || len(header.Values("Content-Encoding")) != 0 {
		return false
	}
	value := values[0]
	if value == "application/json" {
		return true
	}
	mediaType, params, err := mime.ParseMediaType(value)
	if err != nil || mediaType != "application/json" {
		return false
	}
	extendedOrDuplicate := strings.Contains(value, "*") || strings.Count(value, ";") != len(params)
	return !extendedOrDuplicate && (len(params) == 0 || len(params) == 1 && strings.EqualFold(params["charset"], "utf-8"))
}
