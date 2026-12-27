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

	payenqueue "example.com/backend/examples/payments/enqueue"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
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
	if cmd := payworker.WorkerCommand(file, nil); cmd.Run != nil {
		t.Fatal("missing registry builder produced a runnable command")
	}
}

func TestWorkerAssemblyRejectsInvalidInputsBeforeAccess(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if r, err := payworker.EventsWorker(pool, 1, payworker.DemoGateway{}, payworker.EventPublication{CheckAccess: payworker.CheckFactAccess}); r != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("missing publication returned runner=%v, err=%v", r, err)
	}
	newHandler := func() (payworker.OnSettledTx, error) {
		t.Fatal("publication initialized without a corresponding access check")
		return nil, nil
	}
	if r, err := payworker.EventsWorker(pool, 1, payworker.DemoGateway{}, payworker.EventPublication{NewOnSettledTx: newHandler}); r != nil || !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("missing outcome check returned runner=%v, err=%v", r, err)
	}
	for _, tc := range []struct {
		workers int
		gateway payworker.Gateway
	}{
		{0, payworker.DemoGateway{}},
		{1, nil},
	} {
		if r, err := payworker.LocalWorker(pool, tc.workers, tc.gateway); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("local worker: %v, want invalid registry", err)
		}
		newHandler := func() (payworker.OnSettledTx, error) {
			t.Fatal("publication initialized with invalid worker settings")
			return nil, nil
		}
		publication := payworker.EventPublication{CheckAccess: payworker.CheckFactAccess, NewOnSettledTx: newHandler}
		if r, err := payworker.EventsWorker(pool, tc.workers, tc.gateway, publication); r != nil || !errors.Is(err, jobs.ErrRegistry) {
			t.Errorf("events worker: %v, want invalid registry", err)
		}
	}
}

func TestEventWorkerBuildsSettlementHandlerOnce(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	for _, tc := range []struct {
		name  string
		build func(*pgxpool.Pool, int, payworker.Gateway, payworker.EventPublication) (*payworker.Runner, error)
	}{
		{"worker", payworker.EventsWorker},
		{"bridge", payworker.EventsBridgeWorker},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkAccess := func(context.Context, *pgxpool.Pool) error {
				t.Fatal("assembly ran the settlement access check")
				return nil
			}
			calls := 0
			newHandler := func() (payworker.OnSettledTx, error) {
				calls++
				return payworker.RecordFactTx, nil
			}
			publication := payworker.EventPublication{CheckAccess: checkAccess, NewOnSettledTx: newHandler}
			if r, err := tc.build(nil, 1, payworker.DemoGateway{}, publication); r != nil || !errors.Is(err, jobs.ErrAccess) || calls != 0 {
				t.Fatalf("nil pool returned runner=%v, err=%v, handler factory calls=%d", r, err, calls)
			}
			if r, err := tc.build(pool, 1, payworker.DemoGateway{}, publication); r == nil || err != nil || calls != 1 {
				t.Fatalf("valid inputs returned runner=%v, err=%v, handler factory calls=%d", r, err, calls)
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
		{"missing_gateway", &payworker.Worker{Pool: pool, OnSettledTx: noopSettle}, false},
		{"missing_on_settled", &payworker.Worker{Pool: pool, Gateway: payworker.DemoGateway{}}, false},
		{"negative_timeout", &payworker.Worker{Pool: pool, Gateway: payworker.DemoGateway{}, OnSettledTx: noopSettle, CallTimeout: -time.Second}, false},
		{"excessive_timeout", &payworker.Worker{Pool: pool, Gateway: payworker.DemoGateway{}, OnSettledTx: noopSettle, CallTimeout: 10 * time.Second}, false},
		{"valid", &payworker.Worker{Pool: pool, Gateway: payworker.DemoGateway{}, OnSettledTx: noopSettle, CallTimeout: 3 * time.Second}, true},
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

	w := &payworker.Worker{Pool: pool, Gateway: payworker.DemoGateway{}, OnSettledTx: noopSettle}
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
