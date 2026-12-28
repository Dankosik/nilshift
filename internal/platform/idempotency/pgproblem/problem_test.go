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
)

func TestFallbackAfterInfrastructure(t *testing.T) {
	conflict := errors.New("already paid")
	problem := pgproblem.WithFallback(func(w http.ResponseWriter, err error) {
		if !errors.Is(err, conflict) {
			t.Fatalf("unexpected fallback %v", err)
		}
		w.WriteHeader(http.StatusConflict)
	})
	w := httptest.NewRecorder()
	problem(t.Context(), w, nil)
	if w.Body.Len() != 0 {
		t.Fatalf("nil error wrote %s", w.Body)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w = httptest.NewRecorder()
	problem(ctx, w, conflict)
	if w.Body.Len() != 0 {
		t.Fatalf("canceled caller wrote %s", w.Body)
	}
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{conflict, 409, ""},
		{errors.Join(postgres.ErrCommitUnknown, conflict), 500, "outcome_unknown"},
		{idempotency.ErrMismatch, 422, "idempotency_payload_mismatch"},
	} {
		w := httptest.NewRecorder()
		problem(t.Context(), w, tc.err)
		var reply struct {
			Code string `json:"code"`
		}
		if w.Code != tc.status || tc.code != "" && (json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Code != tc.code) {
			t.Fatalf("got %d %s for %v", w.Code, w.Body, tc.err)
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
