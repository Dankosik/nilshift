package command_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/service/configerr"
	"example.com/backend/internal/platform/telemetry/correlation"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestRunLogsOnlyValidOperationNames(t *testing.T) {
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(correlation.NewLogger(&logs))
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
	scope := idempotency.Scope{TenantID: "gallery", PrincipalID: "editor", Operation: "museum.rename", Key: "private-key"}
	observation := command.Observation{Denied: []error{denied}}
	for _, tc := range []struct {
		name  string
		given idempotency.Outcome
		err   error
		want  string
	}{
		{"no_error", "", nil, ""},
		{"unknown_before_deadline", "", errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "unknown"},
		{"unknown_before_required", "", errors.Join(command.Required(command.ErrDenied), postgres.ErrCommitUnknown), "unknown"},
		{"required_before_denied", "", command.Required(command.ErrDenied), "aborted"},
		{"required_before_mismatch", "", command.Required(idempotency.ErrMismatch), "aborted"},
		{"required_before_in_progress", "", command.Required(idempotency.ErrInProgress), "aborted"},
		{"explicit_abort_before_denied", idempotency.OutcomeAborted, denied, "aborted"},
		{"unknown_before_explicit_abort", idempotency.OutcomeAborted, postgres.ErrCommitUnknown, "unknown"},
		{"aborted_before_mismatch", "", errors.Join(postgres.ErrCommitAborted, idempotency.ErrMismatch), "aborted"},
		{"denied_before_mismatch", "", errors.Join(denied, idempotency.ErrMismatch), "denied"},
		{"aborted_before_cancellation", "", errors.Join(postgres.ErrCommitAborted, context.Canceled), "aborted"},
		{"denied_replay", "", errors.Join(errors.New("replay refused"), denied), "denied"},
		{"command_denied", "", errors.Join(command.ErrDenied, idempotency.ErrMismatch), "denied"},
		{"unknown_before_denied", "", errors.Join(command.ErrDenied, idempotency.ErrUnresolved), "unknown"},
		{"unresolved", "", idempotency.ErrUnresolved, "unknown"},
		{"mismatch", "", idempotency.ErrMismatch, "mismatch"},
		{"in_progress", "", idempotency.ErrInProgress, "in_progress"},
		{"deadline", "", context.DeadlineExceeded, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			got, outcome, err := command.Observe(t.Context(), scope, observation, func(context.Context) (int, idempotency.Outcome, error) {
				return 7, tc.given, tc.err
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("observed error = %v, want %v", err, tc.err)
			}
			if err != nil && (got != 0 || outcome != "") {
				t.Fatalf("unconfirmed value escaped: %d %q", got, outcome)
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
			if op, _ := points[0].Attributes.Value("operation"); op.AsString() != scope.Operation || points[0].Attributes.Len() != 2 {
				t.Fatalf("unexpected command labels: %v", points[0].Attributes)
			}
			if out, _ := points[0].Attributes.Value("op_outcome"); out.AsString() != tc.want {
				t.Fatalf("outcome for %v = %v, want %q", tc.err, out, tc.want)
			}
		})
	}
}

func TestRequired(t *testing.T) {
	if err := command.Required(nil); err != nil {
		t.Fatalf("successful effect rejected: %v", err)
	}
	err := command.Required(pgx.ErrNoRows)
	if !errors.Is(err, pgx.ErrNoRows) || !errors.Is(err, command.ErrEffectFailed) {
		t.Fatalf("missing effect row lost its cause or failure marker: %v", err)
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
		Scope:              idempotency.Scope{TenantID: tenant, PrincipalID: principal, Operation: "museum.rename", Key: key},
		PrepareCandidateTx: func(context.Context, pgx.Tx) (int, idempotency.Receipt, error) { return 7, idempotency.Receipt{}, nil },
		ApplyWinnerTx:      func(context.Context, pgx.Tx, int, time.Time) error { return nil },
		Replay:             func(context.Context, idempotency.RowQuerier, idempotency.Receipt) (int, error) { return 7, nil },
	}
	if got, outcome, err := command.Run(t.Context(), postgres.Operation{}, op); !errors.Is(err, command.ErrInvalid) || got != 0 || outcome != "" {
		t.Fatalf("missing preflight returned %d %q %v", got, outcome, err)
	}
	op.CheckBeforeLookup = func() error { return nil }
	typed := command.JSON[int, int]{
		Format: idempotency.JSON[int, int]{ComparisonVersion: 1, ResponseVersion: 1, HTTPStatus: http.StatusCreated},
		Equal:  command.EqualValues[int],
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
		typed.Operation = tc.operation
		result, err := typed.Do(t.Context(), postgres.Operation{}, command.Attempt[int, int]{
			TenantID: tc.tenant, PrincipalID: tc.principal, Key: tc.key,
			Intent: 3, Candidate: 7,
			ApplyTx:              func(context.Context, pgx.Tx, int, int, time.Time) error { return nil },
			LoadAuthorizedIntent: func(context.Context, idempotency.RowQuerier, int) (int, error) { return 3, nil },
		})
		if !errors.Is(err, tc.want) || result != (command.Result[int]{}) {
			t.Errorf("typed scope %+v returned %+v %v, want %v", op.Scope, result, err, tc.want)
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
	attempt := command.Attempt[int, int]{
		TenantID:             "10000000-0000-4000-8000-000000000001",
		PrincipalID:          "20000000-0000-4000-8000-000000000001",
		Key:                  "30000000-0000-4000-8000-000000000001",
		Intent:               3,
		Candidate:            7,
		ApplyTx:              func(context.Context, pgx.Tx, int, int, time.Time) error { return nil },
		LoadAuthorizedIntent: func(context.Context, idempotency.RowQuerier, int) (int, error) { return 3, nil },
	}
	for _, missing := range []string{"apply", "load", "pool"} {
		a, want := attempt, command.ErrInvalid
		switch missing {
		case "apply":
			a.ApplyTx = nil
		case "load":
			a.LoadAuthorizedIntent = nil
		case "pool":
			want = postgres.ErrTarget
		}
		got, err := op.Do(t.Context(), postgres.Operation{}, a)
		if !errors.Is(err, want) || got.Status() != 0 || got.Body() != 0 || got.Replayed() {
			t.Errorf("missing %s returned %+v %v", missing, got, err)
		}
	}
	for _, status := range []int{http.StatusNoContent, http.StatusResetContent} {
		op.Format.HTTPStatus = status
		if err := op.Format.Validate(); err != nil {
			t.Fatalf("historical status %d: %v", status, err)
		}
		got, err := op.Do(t.Context(), postgres.Operation{}, attempt)
		if !errors.Is(err, command.ErrInvalid) || got != (command.Result[int]{}) {
			t.Errorf("bodyless status %d returned %+v %v", status, got, err)
		}
	}
	op.Format.HTTPStatus = http.StatusBadRequest
	if err := op.Validate(); !errors.Is(err, op.Format.Validate()) {
		t.Errorf("format validation error changed: %v", err)
	}
}

func TestRunClassifiesErrorsUsingObservation(t *testing.T) {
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
			op := command.Op[int]{Scope: idempotency.Scope{Operation: "museum.rename"}, Observation: tc.observation}
			got, outcome, err := command.Run(t.Context(), postgres.Operation{}, op)
			if !errors.Is(err, command.ErrInvalid) || got != 0 || outcome != "" {
				t.Fatalf("invalid command returned %d %q %v", got, outcome, err)
			}
			typed := command.JSON[int, int]{Operation: op.Scope.Operation, Observation: tc.observation}
			result, err := typed.Do(t.Context(), postgres.Operation{}, command.Attempt[int, int]{})
			if !errors.Is(err, command.ErrInvalid) || result != (command.Result[int]{}) {
				t.Fatalf("invalid JSON command returned %+v %v", result, err)
			}
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total")
			if len(points) != 1 || points[0].Value != 2 {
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

func TestWithReceiptsRequiresProductChecks(t *testing.T) {
	product := func(context.Context) error { return nil }
	for _, incomplete := range []postgres.Checks{{}, {Schema: product}, {Access: product}} {
		checks := command.WithReceipts(postgres.Observer{}, incomplete)
		if err := checks.Startup(t.Context()); !errors.Is(err, configerr.ErrAssembly) || checks.Ready(t.Context()) {
			t.Errorf("incomplete product checks reached the pool or reported ready: %v", err)
		}
	}
}

func TestChecksRejectNilPool(t *testing.T) {
	product := func(context.Context) error { return nil }
	checks := command.WithReceipts(postgres.Observer{}, postgres.Checks{Schema: product, Access: product})
	if !errors.Is(checks.Startup(t.Context()), postgres.ErrTarget) || checks.Ready(t.Context()) {
		t.Fatal("product checks hid the missing receipt pool")
	}
	standalone := command.ReceiptChecks(postgres.Observer{})
	if !errors.Is(standalone.Startup(t.Context()), postgres.ErrTarget) || standalone.Ready(t.Context()) {
		t.Fatal("standalone receipt checks hid the missing receipt pool")
	}
	if err := command.CheckSchema(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckSchema(nil) = %v, want ErrTarget", err)
	}
	if err := command.CheckAccess(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrTarget", err)
	}
}

func TestMapError(t *testing.T) {
	expired, cancelExpired := context.WithTimeout(t.Context(), 0)
	defer cancelExpired()
	canceled, cancelNow := context.WithCancel(t.Context())
	cancelNow()

	for _, tc := range []struct {
		name    string
		ctx     context.Context
		err     error
		outcome string
		cause   string
	}{
		{"nil_active", t.Context(), nil, "ok", "none"},
		{"nil_expired", expired, nil, "ok", "none"},
		{"nil_canceled", canceled, nil, "ok", "none"},
		{"unresolved", t.Context(), idempotency.ErrUnresolved, "outcome_unknown", "unresolved"},
		{"unresolved_wrapped", t.Context(), fmt.Errorf("replay: %w", idempotency.ErrUnresolved), "outcome_unknown", "unresolved"},
		{"denied", t.Context(), command.ErrDenied, "denied", "denied"},
		{"denied_wrapped", t.Context(), fmt.Errorf("authorize: %w", command.ErrDenied), "denied", "denied"},
		{"mismatch", t.Context(), idempotency.ErrMismatch, "mismatch", "mismatch"},
		{"mismatch_wrapped", t.Context(), fmt.Errorf("intent: %w", idempotency.ErrMismatch), "mismatch", "mismatch"},
		{"unresolved_before_denied", t.Context(), errors.Join(command.ErrDenied, idempotency.ErrUnresolved), "outcome_unknown", "unresolved"},
		{"commit_unknown_before_denied", t.Context(), errors.Join(command.ErrDenied, postgres.ErrCommitUnknown), "outcome_unknown", "failed"},
		{"denied_before_mismatch", t.Context(), errors.Join(idempotency.ErrMismatch, command.ErrDenied), "denied", "denied"},
		{"unresolved_after_deadline", expired, idempotency.ErrUnresolved, "outcome_unknown", "unresolved"},
		{"denied_after_deadline", expired, command.ErrDenied, "denied", "denied"},
		{"mismatch_after_deadline", expired, idempotency.ErrMismatch, "mismatch", "mismatch"},
		{"denied_after_cancel", canceled, command.ErrDenied, "denied", "denied"},
		{"deadline_after_deadline", expired, context.DeadlineExceeded, "timeout", "deadline"},
		{"generic_after_cancel", canceled, errors.New("interrupted"), "canceled", "canceled"},
		{"commit_unknown", canceled, errors.Join(postgres.ErrCommitUnknown, context.DeadlineExceeded), "outcome_unknown", "deadline"},
		{"commit_aborted", canceled, errors.Join(postgres.ErrCommitAborted, pgconn.ErrConnClosed), "aborted", postgres.CauseConnection},
		{"required_privilege", t.Context(), command.Required(&pgconn.PgError{Code: pgerrcode.InsufficientPrivilege}), "unavailable", pgerrcode.InsufficientPrivilege},
		{"timeout", t.Context(), context.DeadlineExceeded, "timeout", "deadline"},
		{"canceled", t.Context(), context.Canceled, "canceled", "canceled"},
		{"unexpected", t.Context(), errors.New("unexpected"), "failed", "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := command.MapError(tc.ctx, tc.err)
			if got.Outcome != tc.outcome || got.Cause != tc.cause || !errors.Is(got.Err, tc.err) {
				t.Fatalf("MapError(%v) = %+v, want outcome=%q cause=%q err=%v", tc.err, got, tc.outcome, tc.cause, tc.err)
			}
		})
	}
}
