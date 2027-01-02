package web

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"mime"
	"net/http"
	"reflect"
	"strings"

	"example.com/backend/internal/platform/service/strict"
)

// JSON marshals value with encoding/json/v2 and writes status with
// Content-Type: application/json; charset=utf-8 and Cache-Control: no-store.
// On marshal failure it resets headers and writes a 500 problem response.
func JSON(w http.ResponseWriter, status int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		internalProblem(w)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// Decode strictly reads and unmarshals a JSON object body up to limit bytes
// into struct T, rejecting unknown members and non-object top-level JSON values.
// Non-struct T responds with 500; unsupported/encoded Content-Type responds
// with 415; oversized bodies respond with 413; malformed JSON or unknown fields
// respond with 400. On any failure it writes the problem response and returns
// the zero value and false.
func Decode[T any](w http.ResponseWriter, r *http.Request, limit int64) (T, bool) {
	var zero T
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		Problem(w, http.StatusInternalServerError)
		return zero, false
	}
	body, ok := ReadJSONBody(w, r, limit)
	if !ok {
		return zero, false
	}
	var fresh T
	if jsontext.Value(body).Kind() != jsontext.KindBeginObject || json.Unmarshal(body, &fresh, json.RejectUnknownMembers(true)) != nil {
		Problem(w, http.StatusBadRequest)
		return zero, false
	}
	return fresh, true
}

// ReadJSONBody requires a single unencoded Content-Type of application/json
// (optionally with charset=utf-8, no extra or extended parameters, and no
// Content-Encoding) and reads at most limit bytes. Writes a problem response
// and returns nil, false on failure.
func ReadJSONBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	return readBody(w, r, limit, jsonMediaType(r.Header))
}

func jsonMediaType(header http.Header) bool {
	value, ok := unencodedContentType(header)
	if !ok {
		return false
	}
	if value == "application/json" {
		return true
	}
	mediaType, params, err := mime.ParseMediaType(value)
	if err != nil || mediaType != "application/json" {
		return false
	}
	if strings.Contains(value, "*") || strings.Count(value, ";") != len(params) {
		return false
	}
	if len(params) == 0 {
		return true
	}
	return len(params) == 1 && strict.EqualFoldASCII(params["charset"], "utf-8")
}
