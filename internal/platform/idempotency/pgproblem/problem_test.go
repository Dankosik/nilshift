package pgproblem_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

func TestCommandProblems(t *testing.T) {
	called := false
	custom := errors.New("custom domain error")
	problem := pgproblem.WithFallback(func(w http.ResponseWriter, err error) {
		called = true
		if errors.Is(err, custom) {
			web.Problem(w, http.StatusConflict)
			return
		}
		web.Error(w, err)
	})
	w := httptest.NewRecorder()
	problem(t.Context(), w, nil)
	if called || w.Body.Len() != 0 {
		t.Fatalf("nil error invoked fallback (%v) or wrote %q", called, w.Body)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w = httptest.NewRecorder()
	problem(ctx, w, custom)
	if called || w.Body.Len() != 0 {
		t.Fatalf("canceled caller invoked fallback (%v) or wrote %q", called, w.Body)
	}
	for _, tc := range []struct {
		err          error
		status       int
		code         string
		wantFallback bool
	}{
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), 500, "outcome_unknown", false},
		{errors.Join(idempotency.ErrUnresolved, web.StatusError(403)), 500, "outcome_unknown", false},
		{idempotency.ErrMismatch, 422, "idempotency_payload_mismatch", false},
		{idempotency.ErrInProgress, 409, "idempotency_in_progress", false},
		{context.DeadlineExceeded, 504, "timeout", false},
		{postgres.ErrCommitAborted, 503, "dependency_unavailable", false},
		{custom, 409, "conflict", true},
		{web.StatusError(403), 403, "forbidden", true},
	} {
		called = false
		w := httptest.NewRecorder()
		problem(t.Context(), w, tc.err)
		var got struct {
			Code string `json:"code"`
		}
		if called != tc.wantFallback || w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Code != tc.code {
			t.Errorf("%v: fallback=%v HTTP %d %s", tc.err, called, w.Code, w.Body)
		}
	}
	fallbackDefault := pgproblem.WithFallback(nil)
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{web.StatusError(403), 403, "forbidden"},
		{custom, 500, "internal"},
	} {
		w := httptest.NewRecorder()
		fallbackDefault(t.Context(), w, tc.err)
		var got struct {
			Code string `json:"code"`
		}
		if w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Code != tc.code {
			t.Errorf("default fallback %v: HTTP %d %s", tc.err, w.Code, w.Body)
		}
	}
}

func TestCanceledCaller(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	if pgproblem.Handle(ctx, w, nil) {
		t.Fatal("cancellation consumed a successful result")
	}
	if !pgproblem.Handle(ctx, w, context.Canceled) || w.Body.Len() != 0 {
		t.Fatal("canceled caller should stop the handler without another write")
	}
	for _, cause := range []error{postgres.ErrCommitUnknown, idempotency.ErrUnresolved} {
		w := httptest.NewRecorder()
		if !pgproblem.Handle(ctx, w, errors.Join(cause, context.Canceled)) {
			t.Fatalf("caller cancellation hid %v", cause)
		}
		var problem struct {
			Code string `json:"code"`
		}
		if w.Code != http.StatusInternalServerError || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Code != "outcome_unknown" {
			t.Fatalf("uncertain write after cancellation: HTTP %d %s", w.Code, w.Body)
		}
	}
}
