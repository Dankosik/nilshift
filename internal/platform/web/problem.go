package web

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/service/strict"
)

const (
	minProblemStatus    = http.StatusBadRequest
	maxProblemStatus    = 599
	statusClientClosed  = 499
	internalProblemJSON = `{"status":500,"code":"internal","title":"Internal Server Error"}`
)

func problemCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "invalid_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusMethodNotAllowed:
		return "method_not_allowed"
	case http.StatusRequestTimeout:
		return "request_timeout"
	case http.StatusConflict:
		return "conflict"
	case http.StatusGone:
		return "gone"
	case http.StatusRequestEntityTooLarge:
		return "too_large"
	case http.StatusUnsupportedMediaType:
		return "unsupported_media_type"
	case http.StatusUnprocessableEntity:
		return "unprocessable_entity"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusInternalServerError:
		return "internal"
	case http.StatusBadGateway:
		return "invalid_reply"
	case http.StatusServiceUnavailable:
		return "unavailable"
	case http.StatusGatewayTimeout:
		return "timeout"
	default:
		return ""
	}
}

// ErrInvalidCursor is translated by Error into a 400 Bad Request problem with
// code "invalid_cursor".
var ErrInvalidCursor = errors.New("invalid cursor")

// StatusError carries an HTTP error status code that Error translates into a
// standard problem response via Problem.
type StatusError int

// Error returns http.StatusText for s.
func (s StatusError) Error() string { return http.StatusText(int(s)) }

// ErrorWith delegates err translation to handle if no status has been written
// yet, falling back to resetting headers and calling Error(w, err) when handle
// is nil or returns without writing a status.
func ErrorWith(w http.ResponseWriter, err error, handle func(http.ResponseWriter, error)) {
	errorWithContext(context.Background(), w, err, handle)
}

func errorWithContext(ctx context.Context, w http.ResponseWriter, err error, handle func(http.ResponseWriter, error)) {
	if handle == nil {
		Error(w, err)
		return
	}
	rw := observedResponse(w)
	if rw == nil {
		rw = newResponse(w, nil)
		w = rw
	} else if rw.status != 0 {
		return
	}
	handle(w, err)
	if rw.status != 0 {
		return
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		interruptedRequest(w, ctx.Err())
		return
	}
	resetHeaders(w)
	Error(w, err)
}

// Error writes a redacted problem response for err: ErrInvalidCursor maps to
// 400 "invalid_cursor", StatusError maps to Problem(w, int(status)), and all
// other errors fall back to 500 Internal Server Error.
func Error(w http.ResponseWriter, err error) {
	if errors.Is(err, ErrInvalidCursor) {
		WriteProblem(w, http.StatusBadRequest, "invalid_cursor", "Restart from the first page")
		return
	}
	if status, ok := errors.AsType[StatusError](err); ok {
		Problem(w, int(status))
		return
	}
	Problem(w, http.StatusInternalServerError)
}

// Problem writes a standard redacted application/problem+json response for
// status using the built-in status code token and http.StatusText. Unmapped or
// non-4xx/5xx status codes fall back to 500 Internal Server Error.
func Problem(w http.ResponseWriter, status int) {
	WriteProblem(w, status, problemCode(status), http.StatusText(status))
}

// OutcomeUnknown writes a 500 problem response with code "outcome_unknown"
// signaling that a keyed write outcome could not be confirmed and only the
// original request with the same operation key may be retried.
func OutcomeUnknown(w http.ResponseWriter) {
	WriteProblem(w, http.StatusInternalServerError, "outcome_unknown", "Retry only the original request with the same operation key")
}

// IdempotencyPayloadMismatch writes a 422 problem response with code
// "idempotency_payload_mismatch" when an operation key is reused with different
// intent.
func IdempotencyPayloadMismatch(w http.ResponseWriter) {
	WriteProblem(w, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", "The operation key is bound to another request")
}

// IdempotencyInProgress writes a 409 problem response with code
// "idempotency_in_progress" when a matching keyed write is still executing.
func IdempotencyInProgress(w http.ResponseWriter) {
	WriteProblem(w, http.StatusConflict, "idempotency_in_progress", "Retry the same request later")
}

// VersionConflict writes a 409 problem response with code "version_conflict"
// for optimistic concurrency precondition failures.
func VersionConflict(w http.ResponseWriter) {
	WriteProblem(w, http.StatusConflict, "version_conflict", "Check the latest version before retrying")
}

// DependencyUnavailable writes a 503 problem response with code
// "dependency_unavailable" when a required backing dependency is unavailable.
func DependencyUnavailable(w http.ResponseWriter) {
	WriteProblem(w, http.StatusServiceUnavailable, "dependency_unavailable", "A dependency is unavailable")
}

// RequestCanceled writes a 499 problem response with code "request_canceled".
func RequestCanceled(w http.ResponseWriter) {
	WriteProblem(w, statusClientClosed, "request_canceled", "Request canceled")
}

func internalProblem(w http.ResponseWriter) {
	resetHeaders(w)
	Problem(w, http.StatusInternalServerError)
}

func interruptedRequest(w http.ResponseWriter, err error) {
	resetHeaders(w)
	if errors.Is(err, context.Canceled) {
		RequestCanceled(w)
		return
	}
	Problem(w, http.StatusInternalServerError)
}

func resetHeaders(w http.ResponseWriter) {
	if rw := observedResponse(w); rw != nil {
		rw.restoreEncoding()
	}
	resetProblemHeaders(w.Header())
}

func resetProblemHeaders(h http.Header) {
	encoding := h.Values("Content-Encoding")
	noStore := h.Get("Cache-Control") == "no-store"
	noReferrer := h.Get("Referrer-Policy") == "no-referrer"
	clear(h)
	for _, value := range encoding {
		h.Add("Content-Encoding", value)
	}
	if noStore {
		h.Set("Cache-Control", "no-store")
	}
	if noReferrer {
		h.Set("Referrer-Policy", "no-referrer")
	}
}

// FieldError describes one redacted field-level validation failure using
// developer-defined Field and Code tokens (never raw user input or error text).
type FieldError struct {
	// Field identifies the invalid input field or path using a non-whitespace token.
	Field string `json:"field"`
	// Code identifies the validation failure reason using a non-whitespace token.
	Code string `json:"code"`
}

type problemDocument struct {
	Status int          `json:"status"`
	Code   string       `json:"code"`
	Title  string       `json:"title"`
	Errors []FieldError `json:"errors,omitempty"`
}

// WriteProblem writes a JSON problem document ({"status", "code", "title"})
// with Content-Type: application/problem+json, removing Location,
// Content-Length, and Transfer-Encoding headers. It is a no-op if a status was
// already written on an observed response, and falls back to 500 Internal
// Server Error if status is outside [400, 599] or code or title is empty.
func WriteProblem(w http.ResponseWriter, status int, code, title string) {
	rw := observedResponse(w)
	if rw != nil && rw.status != 0 {
		return
	}
	if status < minProblemStatus || status > maxProblemStatus || code == "" || title == "" {
		writeInternalFallback(w, rw)
		return
	}
	writeProblemDocument(w, rw, problemDocument{Status: status, Code: code, Title: title})
}

// WriteValidationProblem writes an RFC 9457 application/problem+json response
// with status, code, title, and a non-empty errors array for 400 Bad Request or
// 422 Unprocessable Entity validation failures.
//
// It is a no-op if a status was already written on an observed response, and
// fails closed with 500 Internal Server Error if status is not 400 or 422,
// code is not a clean non-whitespace token, title is not clean trimmed
// non-empty text, fields is empty, or any FieldError carries empty, whitespace,
// control, or invalid UTF-8 tokens.
func WriteValidationProblem(w http.ResponseWriter, status int, code, title string, fields ...FieldError) {
	rw := observedResponse(w)
	if rw != nil && rw.status != 0 {
		return
	}
	if !validValidationProblem(status, code, title, fields) {
		writeInternalFallback(w, rw)
		return
	}
	writeProblemDocument(w, rw, problemDocument{Status: status, Code: code, Title: title, Errors: fields})
}

func validValidationProblem(status int, code, title string, fields []FieldError) bool {
	if (status != http.StatusBadRequest && status != http.StatusUnprocessableEntity) ||
		!strict.CleanToken(code) || !strict.CleanTrimmed(title) || len(fields) == 0 {
		return false
	}
	for _, f := range fields {
		if !strict.CleanToken(f.Field) || !strict.CleanToken(f.Code) {
			return false
		}
	}
	return true
}

func writeProblemDocument(w http.ResponseWriter, rw *response, doc problemDocument) {
	body, err := json.Marshal(doc)
	if err != nil {
		writeInternalFallback(w, rw)
		return
	}
	writeProblemBody(w, rw, doc.Status, doc.Code, body)
}

func writeInternalFallback(w http.ResponseWriter, rw *response) {
	resetProblemHeaders(w.Header())
	writeProblemBody(w, rw, http.StatusInternalServerError, "internal", []byte(internalProblemJSON))
}

func writeProblemBody(w http.ResponseWriter, rw *response, status int, code string, body []byte) {
	if status == http.StatusRequestTimeout {
		resetHeaders(w)
	}
	if rw != nil && rw.code == "" {
		rw.code = code
	}
	w.Header().Del("Location")
	w.Header().Del("Content-Length")
	w.Header().Del("Transfer-Encoding")
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
