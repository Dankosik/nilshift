package web

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"mime"
	"net/http"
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
	body, ok := readBody(w, r, limit, jsonMediaType(r.Header))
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
