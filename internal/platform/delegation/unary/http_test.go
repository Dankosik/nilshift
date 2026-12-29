package unary

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"
)

func TestWriteRPCProblems(t *testing.T) {
	checkProblem := func(t *testing.T, w *httptest.ResponseRecorder, wantHTTP int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != wantHTTP || json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Status != wantHTTP || p.Code != wantCode {
			t.Fatalf("got HTTP %d status %d %s, want %d %s", w.Code, p.Status, p.Code, wantHTTP, wantCode)
		}
		wantChallenge := ""
		if wantHTTP == http.StatusUnauthorized {
			wantChallenge = "Bearer"
		}
		if got := w.Header().Get("WWW-Authenticate"); got != wantChallenge {
			t.Fatalf("got WWW-Authenticate %q, want %q", got, wantChallenge)
		}
	}

	for _, tc := range []struct {
		name     string
		err      error
		wantHTTP int
		wantCode string
	}{
		{"missing_subject", delegation.ErrMissingSubject, 500, "internal"},
		{"expired", identity.ErrExpired, 401, "unauthorized"},
		{"invalid", identity.ErrInvalid, 401, "unauthorized"},
		{"scope_denied", delegation.ErrScopeDenied, 403, "forbidden"},
		{"exchange_denied", delegation.ErrExchangeDenied, 403, "forbidden"},
		{"invalid_reply", delegation.ErrInvalidReply, 502, "invalid_reply"},
		{"timeout", context.DeadlineExceeded, 504, "timeout"},
		{"canceled_live_parent", context.Canceled, 503, "dependency_unavailable"},
		{"unavailable", identity.ErrUnavailable, 503, "dependency_unavailable"},
	} {
		t.Run("exchange/"+tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			Policy("create").Problem(r.Context(), w, &CallError{Stage: exchange, cause: tc.err})
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("exchange/parent_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		Policy("create").Problem(r.Context(), w, &CallError{Stage: exchange, cause: context.Canceled})
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote response: %s", w.Body.String())
		}
	})

	none := CallError{Stage: rpc}
	expired := CallError{Stage: rpc, Expired: true}
	uncommitted := CallError{Stage: rpc, OwnerConfirmedUncommitted: true}
	local := CallError{Stage: beforeDispatch}
	for _, tc := range []struct {
		name     string
		op       operation
		code     codes.Code
		facts    CallError
		wantHTTP int
		wantCode string
	}{
		{"write/invalid_arg", writeOperation, codes.InvalidArgument, none, 400, "invalid_request"},
		{"write/denied", writeOperation, codes.PermissionDenied, none, 403, "forbidden"},
		{"write/unspecified_already_exists", writeOperation, codes.AlreadyExists, none, 500, "outcome_unknown"},
		{"write/unspecified_precondition", writeOperation, codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"write/unauth_live", writeOperation, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"write/unauth_expired", writeOperation, codes.Unauthenticated, expired, 503, "dependency_unavailable"},
		{"write/unavail_uncommitted", writeOperation, codes.Unavailable, uncommitted, 503, "dependency_unavailable"},
		{"write/unavail_unknown", writeOperation, codes.Unavailable, none, 500, "outcome_unknown"},
		{"write/exhausted_uncommitted", writeOperation, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"write/exhausted_unknown", writeOperation, codes.ResourceExhausted, none, 500, "outcome_unknown"},
		{"write/deadline_uncommitted", writeOperation, codes.DeadlineExceeded, uncommitted, 504, "timeout"},
		{"write/deadline_unknown", writeOperation, codes.DeadlineExceeded, none, 500, "outcome_unknown"},
		{"write/canceled_live", writeOperation, codes.Canceled, none, 500, "outcome_unknown"},
		{"write/canceled_uncommitted", writeOperation, codes.Canceled, uncommitted, 500, "internal"},
		{"write/internal_uncommitted", writeOperation, codes.Internal, uncommitted, 500, "internal"},
		{"write/internal", writeOperation, codes.Internal, none, 500, "outcome_unknown"},
		{"write/unknown_status", writeOperation, codes.Unknown, uncommitted, 500, "outcome_unknown"},
		{"write/local_refusal", writeOperation, codes.DeadlineExceeded, local, 504, "timeout"},
		{"read/invalid_arg", readOperation, codes.InvalidArgument, none, 400, "invalid_request"},
		{"read/denied", readOperation, codes.PermissionDenied, none, 403, "forbidden"},
		{"read/not_found", readOperation, codes.NotFound, none, 404, "not_found"},
		{"read/unspecified_already_exists", readOperation, codes.AlreadyExists, none, 500, "internal"},
		{"read/unspecified_precondition", readOperation, codes.FailedPrecondition, none, 500, "internal"},
		{"read/unauth_live", readOperation, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"read/unauth_expired", readOperation, codes.Unauthenticated, expired, 503, "dependency_unavailable"},
		{"read/unavailable", readOperation, codes.Unavailable, none, 503, "dependency_unavailable"},
		{"read/exhausted_uncommitted", readOperation, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"read/exhausted_oversize", readOperation, codes.ResourceExhausted, none, 502, "invalid_reply"},
		{"read/deadline", readOperation, codes.DeadlineExceeded, none, 504, "timeout"},
		{"read/canceled_live", readOperation, codes.Canceled, none, 500, "internal"},
		{"read/internal", readOperation, codes.Internal, none, 500, "internal"},
		{"formatter/zero_operation", "", codes.Unavailable, none, 500, "outcome_unknown"},
		{"formatter/unknown_operation", "other", codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"formatter/read_unknown_status", readOperation, codes.Unknown, none, 500, "internal"},
		{"formatter/local_exhausted", writeOperation, codes.ResourceExhausted, local, 502, "invalid_reply"},
		{"formatter/local_exhausted_with_confirmation", writeOperation, codes.ResourceExhausted, CallError{Stage: beforeDispatch, OwnerConfirmedUncommitted: true}, 503, "dependency_unavailable"},
		{"formatter/local_unavailable", writeOperation, codes.Unavailable, local, 503, "dependency_unavailable"},
		{"formatter/local_internal", writeOperation, codes.Internal, local, 500, "internal"},
		{"formatter/local_canceled", writeOperation, codes.Canceled, local, 500, "internal"},
		{"formatter/local_unknown_status", writeOperation, codes.Unknown, local, 500, "outcome_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			failure := tc.facts
			failure.cause = status.Error(tc.code, tc.code.String())
			failure.Kind = tc.op
			Policy("create").Problem(r.Context(), w, &failure)
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	for _, op := range []operation{readOperation, writeOperation} {
		t.Run(string(op)+"/canceled_parent", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
			Policy("create").Problem(r.Context(), w, &CallError{Stage: rpc, Kind: op, cause: status.Error(codes.Canceled, "Canceled")})
			if w.Body.Len() != 0 {
				t.Fatalf("canceled parent wrote response: %s", w.Body.String())
			}
		})
	}
	rejections := Rejections{
		AlreadyExists:      func(w http.ResponseWriter) { web.Problem(w, http.StatusConflict) },
		FailedPrecondition: web.IdempotencyPayloadMismatch,
	}
	policy := rejections.Policy("create")
	rejections.AlreadyExists = nil
	rejections.FailedPrecondition = nil
	for _, tc := range []struct {
		name     string
		err      error
		wantHTTP int
		wantCode string
	}{
		{"rejections/already_exists", &CallError{Stage: rpc, Kind: writeOperation, cause: status.Error(codes.AlreadyExists, "conflict")}, 409, "conflict"},
		{"rejections/failed_precondition", &CallError{Stage: rpc, Kind: writeOperation, cause: status.Error(codes.FailedPrecondition, "mismatch")}, 422, "idempotency_payload_mismatch"},
		{"rejections/already_exists_before_dispatch", &CallError{Stage: beforeDispatch, Kind: writeOperation, cause: status.Error(codes.AlreadyExists, "conflict")}, 500, "outcome_unknown"},
		{"rejections/failed_precondition_before_dispatch", &CallError{Stage: beforeDispatch, Kind: writeOperation, cause: status.Error(codes.FailedPrecondition, "mismatch")}, 500, "outcome_unknown"},
		{"invalid_reply/read", &CallError{Stage: invalidReply, Kind: readOperation, cause: errors.New("invalid owner reply")}, 502, "invalid_reply"},
		{"invalid_reply/write", &CallError{Stage: invalidReply, Kind: writeOperation, cause: errors.New("invalid owner reply")}, 500, "outcome_unknown"},
		{"config_error", &CallError{Stage: beforeDispatch, Kind: writeOperation, cause: identity.ErrConfig}, 500, "internal"},
		{"non_call_status_error", web.StatusError(http.StatusBadRequest), 400, "invalid_request"},
		{"non_call_plain_error", errors.New("plain"), 500, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/op", nil)
			policy.Problem(r.Context(), w, tc.err)
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
}
