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

func TestObserveErrorOutcome(t *testing.T) {
	denied := errors.New("access denied")
	scope := idempotency.Scope{Operation: "museum.rename"}
	observation := command.Observation{Denied: []error{denied}}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"no_error", nil, ""},
		{"unknown_before_deadline", errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "unknown"},
		{"aborted_before_mismatch", errors.Join(postgres.ErrCommitAborted, idempotency.ErrMismatch), "aborted"},
		{"denied_before_mismatch", errors.Join(denied, idempotency.ErrMismatch), "denied"},
		{"aborted_before_cancellation", errors.Join(postgres.ErrCommitAborted, context.Canceled), "aborted"},
		{"denied_replay", errors.Join(errors.New("replay refused"), denied), "denied"},
		{"unresolved", idempotency.ErrUnresolved, "unknown"},
		{"mismatch", idempotency.ErrMismatch, "mismatch"},
		{"in_progress", idempotency.ErrInProgress, "in_progress"},
		{"deadline", context.DeadlineExceeded, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			_, _, err := command.Observe(t.Context(), scope, observation, func(context.Context) (int, idempotency.Outcome, error) {
				return 0, "", tc.err
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("observed error = %v, want %v", err, tc.err)
			}
			const counter = "idempotency_outcomes_total"
			metrics := oteltest.CollectMetrics(t, reader)
			if tc.want == "" {
				if _, ok := metrics[counter]; ok {
					t.Fatalf("unexpected outcome metric for %v", tc.err)
				}
				return
			}
			points := oteltest.IntSumPoints(t, metrics, counter)
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("operation outcomes = %v", points)
			}
			if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != tc.want {
				t.Fatalf("outcome for %v = %v, want %q", tc.err, out, tc.want)
			}
		})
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

func TestRunRequiresCanonicalReceiptScope(t *testing.T) {
	const (
		tenant    = "10000000-0000-4000-8000-000000000001"
		principal = "20000000-0000-4000-8000-000000000001"
		key       = "30000000-0000-4000-8000-0000000000ab"
	)
	op := command.Op[int]{
		CheckBeforeLookup:  func() error { return nil },
		PrepareCandidateTx: func(context.Context, pgx.Tx) (int, idempotency.Receipt, error) { return 7, idempotency.Receipt{}, nil },
		ApplyWinnerTx:      func(context.Context, pgx.Tx, int) error { return nil },
		Replay:             func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (int, error) { return 7, nil },
	}
	for _, tc := range []struct {
		tenant, principal, operation, key string
		want                              error
	}{
		{tenant, principal, "museum.rename", key, postgres.ErrTarget},
		{"", principal, "museum.rename", key, command.ErrInvalid},
		{tenant, "00000000-0000-0000-0000-000000000000", "museum.rename", key, command.ErrInvalid},
		{tenant, principal, "", key, command.ErrInvalid},
		{tenant, principal, "museum.rename", "30000000-0000-4000-8000-0000000000AB", command.ErrInvalid},
	} {
		op.Scope = idempotency.Scope{TenantID: tc.tenant, PrincipalID: tc.principal, Operation: tc.operation, Key: tc.key}
		got, outcome, err := command.Run(t.Context(), postgres.Operation{}, op)
		if !errors.Is(err, tc.want) || got != 0 || outcome != "" {
			t.Errorf("scope %+v returned %d %q %v, want %v", op.Scope, got, outcome, err, tc.want)
		}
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
	for _, missing := range []string{"apply", "verify"} {
		apply := func(context.Context, pgx.Tx, int) error { return nil }
		verify := func(context.Context, idempotency.RowQuerier, int, int) error { return nil }
		switch missing {
		case "apply":
			apply = nil
		case "verify":
			verify = nil
		}
		got, outcome, err := op.Run(t.Context(), postgres.Operation{}, scope, 3, 7, apply, verify)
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
			got, outcome, err := op.Run(t.Context(), postgres.Operation{}, idempotency.Scope{}, 3, 7, nil, nil)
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

func TestChecksRejectNilPool(t *testing.T) {
	product := func(context.Context) error { return nil }
	checks := command.WithReceipts(postgres.Observer{}, postgres.Checks{Schema: product, Access: product})
	if !errors.Is(checks.Startup(t.Context()), postgres.ErrTarget) || checks.Ready(t.Context()) {
		t.Fatal("product checks hid the missing receipt pool")
	}
	if err := command.CheckSchema(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckSchema(nil) = %v, want ErrTarget", err)
	}
	if err := command.CheckAccess(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrTarget", err)
	}
}
