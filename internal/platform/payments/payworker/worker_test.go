package payworker_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/messaging/event"
	"example.com/backend/internal/platform/messaging/outbox"
	"example.com/backend/internal/platform/payments/payenqueue"
	"example.com/backend/internal/platform/payments/payworker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/service"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

func TestStartupChecksReportPhaseAndPreserveCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pool := postgrestest.ClosedPool(t)
	logs := oteltest.CaptureLogs(t)
	for _, tc := range []struct {
		phase string
		check func(context.Context, *pgxpool.Pool) error
	}{
		{"payments_settlement_mode", payworker.CheckEventsMode},
		{"payments_worker", payworker.CheckAccess},
		{"payments_fact", payworker.CheckFactAccess},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			logs.Reset()
			if err := tc.check(ctx, pool); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled access check returned %v", err)
			}
			var record struct {
				Message string `json:"msg"`
				Phase   string `json:"phase"`
				Level   string `json:"level"`
				Outcome string `json:"outcome"`
			}
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil ||
				record.Message != "jobs_database" || record.Phase != tc.phase || record.Level != "INFO" || record.Outcome != "canceled" {
				t.Fatalf("unexpected access log %q (%v)", logs.String(), err)
			}
		})
	}
	if err := payworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want jobs.ErrAccess", err)
	}
	if err := payworker.CheckFactAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckFactAccess(nil) = %v, want jobs.ErrAccess", err)
	}
}

func TestWorkerConfigAndMaxWorkers(t *testing.T) {
	for _, tc := range []struct {
		configured int
		want       int
		wantErr    error
	}{
		{0, 2, nil},
		{1, 1, nil},
		{10, 10, nil},
		{-1, 0, jobs.ErrConfig},
		{11, 0, jobs.ErrConfig},
	} {
		if got, err := payworker.ResolveMaxWorkers(tc.configured); got != tc.want || !errors.Is(err, tc.wantErr) {
			t.Errorf("ResolveMaxWorkers(%d) = (%d, %v), want (%d, %v)", tc.configured, got, err, tc.want, tc.wantErr)
		}
	}
	file := filepath.Join(t.TempDir(), "worker.yaml")
	if err := os.WriteFile(file, []byte("MaxWorkers: 11"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Load[payworker.WorkerConfig](file); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("invalid YAML MaxWorkers returned %v, want jobs.ErrConfig", err)
	}
	if err := os.WriteFile(file, []byte("MaxWorkers: 0"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Load[payworker.WorkerConfig](file); err != nil {
		t.Fatalf("default YAML MaxWorkers rejected: %v", err)
	}
	if cmd := payworker.WorkerCommand(file, nil, payworker.LocalSettlement()); cmd.Assemble != nil {
		t.Fatal("missing gateway factory produced a runnable command")
	}
	open := func(context.Context, *proc.Scope) (payworker.Gateway, error) { return testGateway{}, nil }
	if cmd := payworker.WorkerCommand(file, open, payworker.EventsSettlement(payworker.Publication{Stream: "PAYMENTS"})); cmd.Assemble != nil {
		t.Fatal("invalid event settlement plan produced a runnable command")
	}
}

func TestSettlementPlanAndVerifierGuards(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	noopEncode := func(payworker.Outcome) (event.Message, error) {
		t.Fatal("encode called during validation")
		return event.Message{}, nil
	}
	noopVerify := func(payworker.Outcome, outbox.Publication) error {
		t.Fatal("verify called before fact lookup")
		return nil
	}
	for _, invalid := range []payworker.Publication{
		{Stream: "PAYMENTS"},
		{Stream: "PAYMENTS.*", Encode: noopEncode},
		{Encode: noopEncode},
	} {
		plan := payworker.EventsSettlement(invalid)
		if r, err := plan.Register(t.Context(), nil, 1, testGateway{}); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid publication Register(nil pool) = (%v, %v), want ErrRegistry", r, err)
		}
		if settle, err := plan.Recorder(); settle != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid publication Recorder = (%v, %v), want ErrRegistry", settle, err)
		}
	}
	for _, tc := range []struct {
		workers int
		gateway payworker.Gateway
	}{{0, testGateway{}}, {1, nil}} {
		if r, err := payworker.LocalSettlement().Register(t.Context(), pool, tc.workers, tc.gateway); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("local Register(%d, %v) = %v, want ErrRegistry", tc.workers, tc.gateway, err)
		}
	}

	validPub := payworker.Publication{Stream: "PAYMENTS", Encode: noopEncode, Verify: noopVerify}
	if r, err := payworker.EventsSettlement(validPub).Register(t.Context(), nil, 1, testGateway{}); r != nil || !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("Register(nil pool) = (%v, %v), want ErrAccess", r, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if r, err := payworker.LocalSettlement().Register(canceled, pool, 1, testGateway{}); r != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Register = (%v, %v), want context.Canceled", r, err)
	}
	r, err := payworker.EventsSettlement(validPub).Register(t.Context(), pool, 1, testGateway{})
	if r == nil || err != nil {
		t.Fatalf("valid Register = (%v, %v)", r, err)
	}
	if err := jobs.Run(t.Context(), pool, r); err == nil {
		t.Fatal("worker started without database access")
	}

	for _, invalid := range []payworker.Publication{{}, {Stream: "PAYMENTS"}, {Verify: noopVerify}, {Stream: "bad stream", Verify: noopVerify}} {
		if v := invalid.Verifier(); v != nil {
			t.Fatalf("invalid publication %+v returned non-nil verifier", invalid)
		}
	}
	verify := validPub.Verifier()
	if verify == nil {
		t.Fatal("valid publication returned nil verifier")
	}
	if err := verify(t.Context(), pool, outbox.Publication{Stream: "OTHER", ID: "019b9523-d718-7871-9e50-8abedb47bcb7"}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("mismatched stream = %v, want outbox.ErrInvalid", err)
	}
	if err := verify(t.Context(), pool, outbox.Publication{Stream: "PAYMENTS", ID: "not-a-uuid"}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("invalid event id = %v, want outbox.ErrInvalid", err)
	}
	if err := verify(t.Context(), nil, outbox.Publication{Stream: "PAYMENTS", ID: "019b9523-d718-7871-9e50-8abedb47bcb7"}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("nil pool verify = %v, want postgres.ErrTarget", err)
	}
	if _, err := payworker.PublicationFact(t.Context(), nil, outbox.Publication{ID: "019b9523-d718-7871-9e50-8abedb47bcb7"}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("PublicationFact(nil pool) = %v, want postgres.ErrTarget", err)
	}
}

func TestWorkerValidationAndGuards(t *testing.T) {
	pool := &pgxpool.Pool{}
	local := &payworker.SettlementRecorder{}
	for _, tc := range []struct {
		name string
		w    *payworker.Worker
		ok   bool
	}{
		{"empty", &payworker.Worker{}, false},
		{"missing_gateway", &payworker.Worker{Pool: pool, Recorder: local}, false},
		{"missing_recorder", &payworker.Worker{Pool: pool, Gateway: testGateway{}}, false},
		{"negative_timeout", &payworker.Worker{Pool: pool, Gateway: testGateway{}, Recorder: local, CallTimeout: -time.Second}, false},
		{"excessive_timeout", &payworker.Worker{Pool: pool, Gateway: testGateway{}, Recorder: local, CallTimeout: 10 * time.Second}, false},
		{"valid", &payworker.Worker{Pool: pool, Gateway: testGateway{}, Recorder: local, CallTimeout: 3 * time.Second}, true},
	} {
		err := tc.w.ValidateWorker()
		if tc.ok && err != nil || !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("%s ValidateWorker() = %v, want ok=%t", tc.name, err, tc.ok)
		}
	}

	w := &payworker.Worker{Pool: pool, Gateway: testGateway{}, Recorder: local}
	err := w.Work(t.Context(), &river.Job[payenqueue.Args]{Args: payenqueue.Args{PaymentID: "not-a-uuid"}})
	if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, payworker.ErrRejected) {
		t.Fatalf("Work(bad id) = %v, want JobCancel(ErrRejected)", err)
	}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{payworker.ErrRejected, "payment_rejected"},
		{payworker.ErrUnconfirmed, "payment_unconfirmed"},
		{payworker.ErrInvalidReply, "payment_invalid_reply"},
	} {
		if re, ok := errors.AsType[jobs.ReasonError](tc.err); !ok || re.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Errorf("payment error %q must report %q", tc.err, tc.want)
		}
	}
	for _, tc := range []struct {
		name    string
		jobID   int64
		attempt payworker.ProviderAttempt
	}{
		{"missing_job", 0, payworker.DirectAttempt},
		{"negative_job", -1, payworker.DirectAttempt},
		{"missing_attempt", 1, ""},
		{"operator_evidence", 1, payworker.EvidenceOperatorVerified},
	} {
		decision, err := payworker.ApplyProviderResultForJobTx(t.Context(), nil, "", payworker.ChargeResult{}, nil, tc.jobID, tc.attempt)
		if decision != (payworker.Decision{}) || !errors.Is(err, payworker.ErrRejected) {
			t.Errorf("%s ApplyProviderResultForJobTx = (%+v, %v), want ErrRejected", tc.name, decision, err)
		}
	}
	if _, err := payworker.ApplyInquiryTx(t.Context(), nil, "", payworker.ChargeResult{}, local); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("ApplyInquiryTx(nil tx) = %v, want jobs.ErrRegistry", err)
	}
	if err := payworker.RejectBeforeDispatchTx(t.Context(), nil, "", 0, "expired", local); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("RejectBeforeDispatchTx(jobID=0) = %v, want ErrRejected", err)
	}
	if err := payworker.RejectBeforeDispatchTx(t.Context(), nil, "", -1, "expired", local); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("RejectBeforeDispatchTx(jobID=-1) = %v, want ErrRejected", err)
	}
	if err := payworker.RejectBeforeDispatchTx(t.Context(), nil, "", 1, "", local); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("RejectBeforeDispatchTx(empty code) = %v, want ErrRejected", err)
	}
	if err := payworker.RejectBeforeDispatchTx(t.Context(), nil, "", 1, strings.Repeat("x", payworker.MaxDeclineCodeBytes+1), local); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("RejectBeforeDispatchTx(long code) = %v, want ErrRejected", err)
	}
	if err := payworker.RejectBeforeDispatchTx(t.Context(), nil, "", 1, "expired", local); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("RejectBeforeDispatchTx(nil tx) = %v, want jobs.ErrRegistry", err)
	}
	if err := (&payworker.Worker{}).Work(t.Context(), &river.Job[payenqueue.Args]{}); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("invalid worker Work() = %v, want jobs.ErrRegistry", err)
	}

	reconcileJob := &river.Job[payenqueue.ReconcileArgs]{Args: payenqueue.ReconcileArgs{PaymentID: "not-a-uuid"}}
	noopStatus := func(context.Context, payworker.Inquiry) (payworker.Observation[struct{}], bool, error) {
		return payworker.Observation[struct{}]{}, false, nil
	}
	noopVerify := func(context.Context, pgx.Tx, struct{}) error { return nil }
	for _, tc := range []struct {
		name   string
		pool   *pgxpool.Pool
		job    *river.Job[payenqueue.ReconcileArgs]
		record *payworker.SettlementRecorder
		status func(context.Context, payworker.Inquiry) (payworker.Observation[struct{}], bool, error)
		verify func(context.Context, pgx.Tx, struct{}) error
	}{
		{"nil_pool", nil, reconcileJob, local, noopStatus, noopVerify},
		{"nil_job", pool, nil, local, noopStatus, noopVerify},
		{"nil_record", pool, reconcileJob, nil, noopStatus, noopVerify},
		{"nil_status", pool, reconcileJob, local, nil, noopVerify},
		{"nil_verify", pool, reconcileJob, local, noopStatus, nil},
	} {
		if err := payworker.Reconcile(t.Context(), tc.pool, tc.job, tc.record, tc.status, tc.verify); !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("Reconcile(%s) = %v, want jobs.ErrRegistry", tc.name, err)
		}
	}
	if err := payworker.Reconcile(t.Context(), pool, reconcileJob, local, noopStatus, noopVerify); !errors.Is(err, payworker.ErrRejected) {
		t.Fatalf("Reconcile(bad id) = %v, want JobCancel(ErrRejected)", err)
	} else if _, canceled := errors.AsType[*river.JobCancelError](err); !canceled {
		t.Fatalf("Reconcile(bad id) = %v, want JobCancelError", err)
	}
	closedPool := postgrestest.ClosedPool(t)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name string
		id   string
	}{
		{"periodic_empty_id", ""},
		{"valid_targeted_id", "019a0000-0000-7000-8000-000000000001"},
	} {
		job := &river.Job[payenqueue.ReconcileArgs]{Args: payenqueue.ReconcileArgs{PaymentID: tc.id}}
		if err := payworker.Reconcile(canceled, closedPool, job, local, noopStatus, noopVerify); !errors.Is(err, context.Canceled) || errors.Is(err, payworker.ErrRejected) {
			t.Errorf("Reconcile(%s) = %v, want context.Canceled", tc.name, err)
		}
	}
}

func TestApplyStopBudget(t *testing.T) {
	payworker.ApplyStopBudget(nil)

	pool := postgrestest.ClosedPool(t)
	newRegistry := func(t *testing.T) *jobs.Registry {
		t.Helper()
		r, err := payworker.LocalSettlement().Register(t.Context(), pool, 1, testGateway{})
		if err != nil {
			t.Fatalf("Register() = %v", err)
		}
		return r
	}

	matching := newRegistry(t)
	matching.SetStopBudget(6*time.Second, 8*time.Second)
	matching.RequireDrainReserve(2 * time.Second)
	if err := matching.Validate(); err != nil {
		t.Fatalf("matching 6s/8s budget rejected: %v", err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*jobs.Registry)
	}{
		{"different_soft_stop", func(r *jobs.Registry) { r.SetStopBudget(5*time.Second, 8*time.Second) }},
		{"different_total_drain", func(r *jobs.Registry) { r.SetStopBudget(6*time.Second, 7*time.Second) }},
		{"reserve_exceeds_window", func(r *jobs.Registry) { r.RequireDrainReserve(2*time.Second + time.Millisecond) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRegistry(t)
			tc.mutate(r)
			if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("%s Validate() = %v, want jobs.ErrRegistry", tc.name, err)
			}
		})
	}
}

type testGateway struct{ payworker.Gateway }
