package payworker_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/jobs"
	payenqueue "example.com/backend/internal/platform/paymentjob"
	payworker "example.com/backend/internal/platform/paymentworker"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/service"
)

func TestStartupChecksReportPhaseAndPreserveCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pool := postgrestest.ClosedPool(t)
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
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
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatalf("expected one structured log entry, got %q: %v", logs.String(), err)
			}
			if record.Message != "jobs_database" || record.Phase != tc.phase || record.Level != "INFO" || record.Outcome != "canceled" {
				t.Fatalf("unexpected access log %+v, want INFO jobs_database with phase %q and canceled outcome", record, tc.phase)
			}
		})
	}
}

func TestWorkerConfigBeforeStartup(t *testing.T) {
	file := filepath.Join(t.TempDir(), "worker.yaml")
	for _, raw := range []string{"MaxWorkers: -1", "MaxWorkers: 11"} {
		if err := os.WriteFile(file, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := service.Load[payworker.WorkerConfig](file); !errors.Is(err, jobs.ErrConfig) {
			t.Errorf("%s loaded with error %v, want invalid config", raw, err)
		}
	}
	if err := os.WriteFile(file, []byte("MaxWorkers: 0"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Load[payworker.WorkerConfig](file); err != nil {
		t.Fatalf("default concurrency rejected: %v", err)
	}
	if cmd := payworker.WorkerCommand(file, nil, nil); cmd.Assemble != nil {
		t.Fatal("missing registry builder produced a runnable command")
	}
}

func TestWorkerAssemblyRejectsInvalidInputsBeforeAccess(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, invalid := range []payworker.Publication{
		{Stream: "PAYMENTS"},
		{Encode: func(payworker.Outcome) (event.Message, error) {
			t.Fatal("publication encoded without a stream")
			return event.Message{}, nil
		}},
	} {
		if r, err := payworker.EventsWorker(t.Context(), pool, 1, testGateway{}, invalid); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid publication returned registry=%v, err=%v", r, err)
		}
	}
	for _, tc := range []struct {
		workers int
		gateway payworker.Gateway
	}{
		{0, testGateway{}},
		{1, nil},
	} {
		if r, err := payworker.LocalWorker(t.Context(), pool, tc.workers, tc.gateway); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("local worker: %v, want invalid registry", err)
		}
		if r, err := payworker.EventsWorker(t.Context(), pool, tc.workers, tc.gateway, payworker.Publication{Stream: "PAYMENTS", Encode: func(payworker.Outcome) (event.Message, error) {
			t.Fatal("publication initialized with invalid worker settings")
			return event.Message{}, nil
		}}); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("events worker: %v, want invalid registry", err)
		}
	}
}

func TestEventWorkerDefersAccessUntilStartup(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name  string
		build func(context.Context, *pgxpool.Pool, int, payworker.Gateway, payworker.Publication) (*jobs.Registry, error)
	}{
		{"worker", payworker.EventsWorker},
		{"bridge", payworker.EventsBridgeWorker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publication := payworker.Publication{Stream: "PAYMENTS", Encode: func(payworker.Outcome) (event.Message, error) {
				t.Fatal("assembly attempted to encode a payment")
				return event.Message{}, nil
			}}
			if r, err := tc.build(t.Context(), nil, 1, testGateway{}, publication); r != nil || !errors.Is(err, jobs.ErrAccess) {
				t.Fatalf("nil pool returned registry=%v, err=%v", r, err)
			}
			r, err := tc.build(t.Context(), pool, 1, testGateway{}, publication)
			if r == nil || err != nil {
				t.Fatalf("valid inputs returned registry=%v, err=%v", r, err)
			}
			if err := jobs.Run(t.Context(), pool, r); err == nil {
				t.Fatal("worker started without database access")
			}
		})
	}
}

func TestResolveMaxWorkers(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int
		want       int
		wantErr    error
	}{
		{"default", 0, 2, nil},
		{"minimum", 1, 1, nil},
		{"maximum", 10, 10, nil},
		{"negative", -1, 0, jobs.ErrConfig},
		{"over_limit", 11, 0, jobs.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := payworker.ResolveMaxWorkers(tc.configured)
			if got != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ResolveMaxWorkers(%d) = (%d, %v), want (%d, %v)", tc.configured, got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestWorkerValidation(t *testing.T) {
	pool := &pgxpool.Pool{}
	noopSettle := func(context.Context, pgx.Tx, payworker.Outcome) error { return nil }

	for _, tc := range []struct {
		name string
		w    *payworker.Worker
		ok   bool
	}{
		{"empty", &payworker.Worker{}, false},
		{"missing_gateway", &payworker.Worker{Pool: pool, RecordSettlementTx: noopSettle}, false},
		{"missing_on_settled", &payworker.Worker{Pool: pool, Gateway: testGateway{}}, false},
		{"negative_timeout", &payworker.Worker{Pool: pool, Gateway: testGateway{}, RecordSettlementTx: noopSettle, CallTimeout: -time.Second}, false},
		{"excessive_timeout", &payworker.Worker{Pool: pool, Gateway: testGateway{}, RecordSettlementTx: noopSettle, CallTimeout: 10 * time.Second}, false},
		{"valid", &payworker.Worker{Pool: pool, Gateway: testGateway{}, RecordSettlementTx: noopSettle, CallTimeout: 3 * time.Second}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.ValidateWorker()
			if tc.ok && err != nil {
				t.Fatalf("ValidateWorker() = %v, want nil", err)
			}
			if !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("ValidateWorker() = %v, want jobs.ErrRegistry", err)
			}
		})
	}

	w := &payworker.Worker{Pool: pool, Gateway: testGateway{}, RecordSettlementTx: noopSettle}
	err := w.Work(t.Context(), &river.Job[payenqueue.Args]{Args: payenqueue.Args{PaymentID: "not-a-uuid"}})
	cancelErr, ok := errors.AsType[*river.JobCancelError](err)
	if !ok || !errors.Is(cancelErr, payworker.ErrRejected) {
		t.Fatalf("Work(bad id) = %v, want JobCancel(ErrRejected)", err)
	}
	if err := payworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want jobs.ErrAccess", err)
	}
	if err := payworker.CheckFactAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckFactAccess(nil) = %v, want jobs.ErrAccess", err)
	}
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{payworker.ErrRejected, "payment_rejected"},
		{payworker.ErrUnconfirmed, "payment_unconfirmed"},
		{payworker.ErrInvalidReply, "payment_invalid_reply"},
	} {
		re, ok := errors.AsType[jobs.ReasonError](tc.err)
		if !ok || re.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Errorf("payment error %q must report %q in both Error and JobReason", tc.err, tc.want)
		}
	}
}

func TestApplyExecutionRejectsInvalidAttempt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		jobID   int64
		attempt payworker.ProviderAttempt
	}{
		{"missing_job", 0, payworker.DirectAttempt},
		{"missing_attempt", 1, ""},
		{"operator_evidence", 1, payworker.EvidenceOperatorVerified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decision, err := payworker.ApplyProviderResultForJobTx(t.Context(), nil, "", payworker.ChargeResult{}, nil, tc.jobID, tc.attempt)
			if decision != (payworker.Decision{}) || !errors.Is(err, payworker.ErrRejected) {
				t.Fatalf("ApplyProviderResultForJobTx returned decision=%+v err=%v, want zero decision and ErrRejected", decision, err)
			}
		})
	}
}

func TestEventSettlementRequiresContract(t *testing.T) {
	for _, p := range []payworker.Publication{
		{Stream: "PAYMENTS"},
		{Encode: func(payworker.Outcome) (event.Message, error) { return event.Message{}, nil }},
	} {
		if settle, err := payworker.EventsSettlement(p).Recorder(); settle != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("invalid contract accepted: %v", err)
		}
	}
}

type testGateway struct{ payworker.Gateway }
