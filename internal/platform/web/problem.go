package web

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
)

var problemCodes = map[int]string{
	http.StatusBadRequest:            "invalid_request",
	http.StatusUnauthorized:          "unauthorized",
	http.StatusForbidden:             "forbidden",
	http.StatusNotFound:              "not_found",
	http.StatusMethodNotAllowed:      "method_not_allowed",
	http.StatusRequestTimeout:        "request_timeout",
	http.StatusConflict:              "conflict",
	http.StatusGone:                  "gone",
	http.StatusRequestEntityTooLarge: "too_large",
	http.StatusUnsupportedMediaType:  "unsupported_media_type",
	http.StatusUnprocessableEntity:   "unprocessable_entity",
	http.StatusTooManyRequests:       "rate_limited",
	http.StatusInternalServerError:   "internal",
	http.StatusBadGateway:            "invalid_reply",
	http.StatusServiceUnavailable:    "unavailable",
	http.StatusGatewayTimeout:        "timeout",
}

var ErrInvalidCursor = errors.New("invalid cursor")

type StatusError int

func (s StatusError) Error() string { return http.StatusText(int(s)) }

func ErrorWith(w http.ResponseWriter, err error, handle func(http.ResponseWriter, error)) {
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
	if rw.status == 0 {
		resetHeaders(w)
		Error(w, err)
	}
}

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

func Problem(w http.ResponseWriter, status int) {
	WriteProblem(w, status, problemCodes[status], http.StatusText(status))
}

func OutcomeUnknown(w http.ResponseWriter) {
	WriteProblem(w, http.StatusInternalServerError, "outcome_unknown", "Retry only the original request with the same operation key")
}

func IdempotencyPayloadMismatch(w http.ResponseWriter) {
	WriteProblem(w, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", "The operation key is bound to another request")
}

func IdempotencyInProgress(w http.ResponseWriter) {
	WriteProblem(w, http.StatusConflict, "idempotency_in_progress", "Retry the same request later")
}

func VersionConflict(w http.ResponseWriter) {
	WriteProblem(w, http.StatusConflict, "version_conflict", "Check the latest version before retrying")
}

func DependencyUnavailable(w http.ResponseWriter) {
	WriteProblem(w, http.StatusServiceUnavailable, "dependency_unavailable", "A dependency is unavailable")
}

func RequestCanceled(w http.ResponseWriter) {
	WriteProblem(w, 499, "request_canceled", "Request canceled")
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

func WriteProblem(w http.ResponseWriter, status int, code, title string) {
	rw := observedResponse(w)
	if rw != nil && rw.status != 0 {
		return
	}
	if status < 400 || status > 599 || code == "" || title == "" {
		resetProblemHeaders(w.Header())
		status = http.StatusInternalServerError
		code, title = problemCodes[status], http.StatusText(status)
	}
	body, err := json.Marshal(struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}{Status: status, Code: code, Title: title})
	if err != nil {
		resetProblemHeaders(w.Header())
		Problem(w, http.StatusInternalServerError)
		return
	}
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
