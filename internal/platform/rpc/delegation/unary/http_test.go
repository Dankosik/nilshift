package unary

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/rpc/delegation"
	"example.com/backend/internal/platform/telemetry/oteltest"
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
			Policy("create").Problem(r.Context(), w, &CallError{Stage: StageExchange, cause: tc.err})
			checkProblem(t, w, tc.wantHTTP, tc.wantCode)
		})
	}
	t.Run("exchange/parent_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/op", nil)
		Policy("create").Problem(r.Context(), w, &CallError{Stage: StageExchange, cause: context.Canceled})
		if w.Body.Len() != 0 {
			t.Fatalf("canceled parent wrote response: %s", w.Body.String())
		}
	})

	none := CallError{Stage: StageRPC}
	expired := CallError{Stage: StageRPC, Expired: true}
	uncommitted := CallError{Stage: StageRPC, OwnerConfirmedUncommitted: true}
	local := CallError{Stage: StageBeforeInvoke}
	for _, tc := range []struct {
		name     string
		op       Operation
		code     codes.Code
		facts    CallError
		wantHTTP int
		wantCode string
	}{
		{"write/invalid_arg", OperationWrite, codes.InvalidArgument, none, 400, "invalid_request"},
		{"write/denied", OperationWrite, codes.PermissionDenied, none, 403, "forbidden"},
		{"write/not_found", OperationWrite, codes.NotFound, none, 500, "outcome_unknown"},
		{"write/unspecified_already_exists", OperationWrite, codes.AlreadyExists, none, 500, "outcome_unknown"},
		{"write/unspecified_precondition", OperationWrite, codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"write/unauth_live", OperationWrite, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"write/unauth_expired", OperationWrite, codes.Unauthenticated, expired, 503, "dependency_unavailable"},
		{"write/unavail_uncommitted", OperationWrite, codes.Unavailable, uncommitted, 503, "dependency_unavailable"},
		{"write/unavail_unknown", OperationWrite, codes.Unavailable, none, 500, "outcome_unknown"},
		{"write/exhausted_uncommitted", OperationWrite, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"write/exhausted_unknown", OperationWrite, codes.ResourceExhausted, none, 500, "outcome_unknown"},
		{"write/deadline_uncommitted", OperationWrite, codes.DeadlineExceeded, uncommitted, 504, "timeout"},
		{"write/deadline_unknown", OperationWrite, codes.DeadlineExceeded, none, 500, "outcome_unknown"},
		{"write/canceled_live", OperationWrite, codes.Canceled, none, 500, "outcome_unknown"},
		{"write/canceled_uncommitted", OperationWrite, codes.Canceled, uncommitted, 500, "internal"},
		{"write/internal_uncommitted", OperationWrite, codes.Internal, uncommitted, 500, "internal"},
		{"write/internal", OperationWrite, codes.Internal, none, 500, "outcome_unknown"},
		{"write/unknown_status", OperationWrite, codes.Unknown, uncommitted, 500, "outcome_unknown"},
		{"write/local_refusal", OperationWrite, codes.DeadlineExceeded, local, 504, "timeout"},
		{"read/invalid_arg", OperationRead, codes.InvalidArgument, none, 400, "invalid_request"},
		{"read/denied", OperationRead, codes.PermissionDenied, none, 403, "forbidden"},
		{"read/not_found", OperationRead, codes.NotFound, none, 404, "not_found"},
		{"read/unspecified_already_exists", OperationRead, codes.AlreadyExists, none, 500, "internal"},
		{"read/unspecified_precondition", OperationRead, codes.FailedPrecondition, none, 500, "internal"},
		{"read/unauth_live", OperationRead, codes.Unauthenticated, none, 503, "dependency_unavailable"},
		{"read/unauth_expired", OperationRead, codes.Unauthenticated, expired, 503, "dependency_unavailable"},
		{"read/unavailable", OperationRead, codes.Unavailable, none, 503, "dependency_unavailable"},
		{"read/exhausted_uncommitted", OperationRead, codes.ResourceExhausted, uncommitted, 503, "dependency_unavailable"},
		{"read/exhausted_oversize", OperationRead, codes.ResourceExhausted, none, 502, "invalid_reply"},
		{"read/deadline", OperationRead, codes.DeadlineExceeded, none, 504, "timeout"},
		{"read/canceled_live", OperationRead, codes.Canceled, none, 500, "internal"},
		{"read/internal", OperationRead, codes.Internal, none, 500, "internal"},
		{"formatter/zero_operation", "", codes.Unavailable, none, 500, "outcome_unknown"},
		{"formatter/unknown_operation", "other", codes.FailedPrecondition, none, 500, "outcome_unknown"},
		{"formatter/read_unknown_status", OperationRead, codes.Unknown, none, 500, "internal"},
		{"formatter/local_exhausted", OperationWrite, codes.ResourceExhausted, local, 413, "too_large"},
		{"formatter/read_local_exhausted", OperationRead, codes.ResourceExhausted, local, 502, "invalid_reply"},
		{"formatter/local_exhausted_with_confirmation", OperationWrite, codes.ResourceExhausted, CallError{Stage: StageBeforeInvoke, OwnerConfirmedUncommitted: true}, 503, "dependency_unavailable"},
		{"formatter/local_unavailable", OperationWrite, codes.Unavailable, local, 503, "dependency_unavailable"},
		{"formatter/local_internal", OperationWrite, codes.Internal, local, 500, "internal"},
		{"formatter/local_canceled", OperationWrite, codes.Canceled, local, 500, "internal"},
		{"formatter/local_unknown_status", OperationWrite, codes.Unknown, local, 500, "outcome_unknown"},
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
	for _, tc := range []struct {
		name        string
		err         error
		wantUnknown bool
	}{
		{"write_rpc_unknown", &CallError{Stage: StageRPC, Kind: OperationWrite, cause: status.Error(codes.Canceled, "Canceled")}, true},
		{"write_rpc_uncommitted", &CallError{Stage: StageRPC, Kind: OperationWrite, OwnerConfirmedUncommitted: true, cause: status.Error(codes.Canceled, "Canceled")}, false},
		{"write_before_invoke", &CallError{Stage: StageBeforeInvoke, Kind: OperationWrite, cause: status.Error(codes.Canceled, "Canceled")}, false},
		{"read_rpc", &CallError{Stage: StageRPC, Kind: OperationRead, cause: status.Error(codes.Canceled, "Canceled")}, false},
		{"plain_canceled", context.Canceled, false},
	} {
		t.Run("canceled_parent/"+tc.name, func(t *testing.T) {
			spans := oteltest.RecordSpans(t)
			ctx, cancel := context.WithCancel(t.Context())
			spanCtx, span := otel.Tracer("test").Start(ctx, tc.name)
			cancel()
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(spanCtx, http.MethodPost, "/v1/op", nil)
			Policy("create").Problem(r.Context(), w, tc.err)
			span.End()
			if w.Body.Len() != 0 {
				t.Fatalf("canceled parent wrote response: %s", w.Body.String())
			}
			ended := spans.Ended()
			if len(ended) != 1 {
				t.Fatalf("recorded %d spans, want 1", len(ended))
			}
			st := ended[0].Status()
			if tc.wantUnknown {
				if st.Code != otelcodes.Error || st.Description != "outcome_unknown" {
					t.Fatalf("span status = (%v, %q), want (Error, outcome_unknown)", st.Code, st.Description)
				}
			} else if st.Code != otelcodes.Unset || st.Description != "" {
				t.Fatalf("span status = (%v, %q), want unset", st.Code, st.Description)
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
		{"rejections/already_exists", &CallError{Stage: StageRPC, Kind: OperationWrite, cause: status.Error(codes.AlreadyExists, "conflict")}, 409, "conflict"},
		{"rejections/failed_precondition", &CallError{Stage: StageRPC, Kind: OperationWrite, cause: status.Error(codes.FailedPrecondition, "mismatch")}, 422, "idempotency_payload_mismatch"},
		{"rejections/already_exists_before_dispatch", &CallError{Stage: StageBeforeInvoke, Kind: OperationWrite, cause: status.Error(codes.AlreadyExists, "conflict")}, 500, "outcome_unknown"},
		{"rejections/failed_precondition_before_dispatch", &CallError{Stage: StageBeforeInvoke, Kind: OperationWrite, cause: status.Error(codes.FailedPrecondition, "mismatch")}, 500, "outcome_unknown"},
		{"invalid_reply/read", &CallError{Stage: StageInvalidReply, Kind: OperationRead, cause: errors.New("invalid owner reply")}, 502, "invalid_reply"},
		{"invalid_reply/write", &CallError{Stage: StageInvalidReply, Kind: OperationWrite, cause: errors.New("invalid owner reply")}, 500, "outcome_unknown"},
		{"config_error", &CallError{Stage: StageBeforeInvoke, Kind: OperationWrite, cause: identity.ErrConfig}, 500, "internal"},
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
