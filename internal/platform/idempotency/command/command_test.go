package command_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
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
			Observation:       command.Observation{LogMessage: "payment start", Denied: []error{denied}},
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
	if got := (command.Observation{}).ErrorOutcome(nil); got != "" {
		t.Fatalf("no error classified as %q", got)
	}
	denied := errors.New("access denied")
	for _, tc := range []struct {
		err  error
		want idempotency.Outcome
	}{
		{errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "unknown"},
		{errors.Join(postgres.ErrCommitAborted, idempotency.ErrMismatch), "aborted"},
		{errors.Join(denied, idempotency.ErrMismatch), "denied"},
		{errors.Join(postgres.ErrCommitAborted, context.Canceled), "aborted"},
		{errors.Join(errors.New("replay refused"), denied), "denied"},
		{idempotency.ErrUnresolved, "unknown"},
		{idempotency.ErrMismatch, "mismatch"},
		{idempotency.ErrInProgress, "in_progress"},
		{context.DeadlineExceeded, ""},
	} {
		if got := (command.Observation{Denied: []error{denied}}).ErrorOutcome(tc.err); got != tc.want {
			t.Errorf("outcome for %v = %q, want %q", tc.err, got, tc.want)
		}
	}
}

func TestMissingPreflight(t *testing.T) {
	value, outcome, err := command.Run(t.Context(), postgres.Operation{}, command.Op[int]{})
	if !errors.Is(err, command.ErrInvalid) || value != 0 || outcome != "" {
		t.Fatalf("invalid command = %v, %v, %v", value, outcome, err)
	}
	if _, _, err := command.Observe[int](t.Context(), idempotency.Scope{}, command.Observation{}, nil); !errors.Is(err, command.ErrInvalid) {
		t.Fatalf("missing operation = %v", err)
	}
}

func TestJSONRequiresExplicitComparisonAndCompleteCallbacks(t *testing.T) {
	op := command.JSON[int, int]{
		Operation: "museum.rename",
		Format:    idempotency.JSON[int, int]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: 200},
	}
	if !errors.Is(op.Validate(), command.ErrInvalid) {
		t.Fatal("implicit intent equality")
	}
	op.Equal = command.EqualValues[int]
	if err := op.Validate(); err != nil {
		t.Fatal(err)
	}
	scope := idempotency.Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	for _, missing := range []string{"plan", "apply", "verify"} {
		plan := func(context.Context, pgx.Tx) (int, error) { return 7, nil }
		apply := func(context.Context, pgx.Tx, int) error { return nil }
		verify := func(context.Context, idempotency.RowQuerier, int, int) error { return nil }
		switch missing {
		case "plan":
			plan = nil
		case "apply":
			apply = nil
		case "verify":
			verify = nil
		}
		got, outcome, err := op.Run(t.Context(), postgres.Operation{}, scope, 3, plan, apply, verify)
		if !errors.Is(err, command.ErrInvalid) || got != 0 || outcome != "" {
			t.Errorf("missing %s returned %d %q %v", missing, got, outcome, err)
		}
	}
}

func TestJSONClassifiesErrorsUsingObservation(t *testing.T) {
	denied := []error{errors.New("access denied"), command.ErrInvalid}
	for _, tc := range []struct {
		want        string
		observation command.Observation
	}{
		{"denied", command.Observation{Denied: denied}},
		{"unknown", command.Observation{Denied: denied, Unknown: command.ErrInvalid}},
	} {
		t.Run(tc.want, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			op := command.JSON[int, int]{Operation: "museum.rename", Observation: tc.observation}
			got, outcome, err := op.Run(t.Context(), postgres.Operation{}, idempotency.Scope{}, 3, nil, nil, nil)
			if !errors.Is(err, command.ErrInvalid) || got != 0 || outcome != "" {
				t.Fatalf("invalid command returned %d %q %v", got, outcome, err)
			}
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("operation outcomes = %v", points)
			}
			if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != tc.want {
				t.Fatalf("outcome = %v, want %s", out, tc.want)
			}
		})
	}
}

func TestObservePreservesDeadlineAndOuterReference(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	parent, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	deadline, _ := parent.Deadline()
	scope := idempotency.Scope{TenantID: "gallery", PrincipalID: "editor", Operation: "catalog.edit", Key: "requested"}
	const outer = "0123456789abcdef"
	parent = correlation.WithOperationRef(parent, outer)
	got, outcome, err := command.Observe(parent, scope, command.Observation{}, func(ctx context.Context) (int, idempotency.Outcome, error) {
		if until, _ := ctx.Deadline(); !until.Equal(deadline) || correlation.OperationRef(ctx) != outer {
			t.Fatal("observation changed the budget or correlation")
		}
		return 7, idempotency.OutcomeCreated, errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded)
	})
	if !errors.Is(err, postgres.ErrCommitUnknown) || got != 0 || outcome != "" {
		t.Fatalf("unconfirmed value escaped: %d %q %v", got, outcome, err)
	}
	points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
	if len(points) != 1 || points[0].Value != 1 {
		t.Fatalf("operation outcomes = %v", points)
	}
	if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != "unknown" {
		t.Fatalf("outcome = %v", out)
	}
}
