package command_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"testing"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
)

func TestRunLogsOnlyValidOperationNames(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(service.NewLogger(&logs))
	denied := errors.New("access denied")
	for operation, want := range map[string]any{"payment.start": "payment.start", "private@example.test": nil} {
		logs.Reset()
		_, _, err := command.Run(t.Context(), postgres.Operation{}, command.Op[int]{
			Scope:             idempotency.Scope{Operation: operation, Key: "private-key"},
			Timeout:           time.Second,
			LogMessage:        "payment start",
			Denied:            denied,
			CheckBeforeLookup: func() error { return denied },
		})
		if !errors.Is(err, denied) {
			t.Fatal(err)
		}
		var record map[string]any
		if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != "payment start" || record["op_outcome"] != "denied" || bytes.Contains(logs.Bytes(), []byte("private")) {
			t.Fatalf("unexpected command log %s", &logs)
		}
		if record["operation"] != want {
			t.Errorf("operation %q logged as %s", operation, &logs)
		}
	}
}

func TestErrorOutcome(t *testing.T) {
	if got := command.ErrorOutcome(nil, nil); got != "" {
		t.Fatalf("no error classified as %q", got)
	}
	denied := errors.New("access denied")
	for _, tc := range []struct {
		err  error
		want idempotency.Outcome
	}{
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "unknown"},
		{errors.Join(postgres.ErrCommitAborted, context.Canceled), "aborted"},
		{errors.Join(errors.New("replay refused"), denied), "denied"},
		{idempotency.ErrUnresolved, "unknown"},
		{idempotency.ErrMismatch, "mismatch"},
		{idempotency.ErrInProgress, "in_progress"},
		{context.DeadlineExceeded, ""},
	} {
		if got := command.ErrorOutcome(tc.err, denied); got != tc.want {
			t.Errorf("outcome for %v = %q, want %q", tc.err, got, tc.want)
		}
	}
}
