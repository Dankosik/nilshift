//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/worker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/telemetry/oteltest"
)

type commitTracer func(*pgx.Conn)

func (f commitTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.EqualFold(q.SQL, "commit") {
		f(conn)
	}
	return ctx
}

func (commitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type jobRowState struct {
	state   string
	attempt int
}

type holdRowState struct {
	status       string
	releaseCount int64
	released     bool
}

func awaitJobState(t *testing.T, ctx context.Context, control *pgx.Conn, jobID int64, wantState string) jobRowState {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	got, err := backoff.Retry(waitCtx, func() (jobRowState, error) {
		var row jobRowState
		err := control.QueryRow(waitCtx, `SELECT state::text, attempt FROM app.river_job WHERE id = $1`, jobID).Scan(&row.state, &row.attempt)
		if err != nil {
			return jobRowState{}, backoff.Permanent(err)
		}
		if row.state != wantState {
			return jobRowState{}, errors.New("job not yet in expected state")
		}
		return row, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("await job %d state %q: %v", jobID, wantState, err)
	}
	return got
}

func loadHold(t *testing.T, ctx context.Context, control *pgx.Conn, holdID string) holdRowState {
	t.Helper()
	var row holdRowState
	err := control.QueryRow(ctx, `SELECT status, release_count, released_at IS NOT NULL FROM app.holds WHERE id = $1`, holdID).
		Scan(&row.status, &row.releaseCount, &row.released)
	if err != nil {
		t.Fatalf("load hold %s: %v", holdID, err)
	}
	return row
}

func TestHoldWorkerLifecycleAndCommitConfirmation(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	db := postgrestest.Start(t, "../cmd/migrate")
	control := db.MigratorConn(t)

	appPool, err := postgres.NewPool(ctx, worker.Owner, db.App)
	check(err)
	t.Cleanup(appPool.Close)

	var prod *worker.Producer
	resources, err := proc.Assemble(func(life *proc.Scope) error {
		var attachErr error
		prod, attachErr = worker.Attach(life, appPool)
		return attachErr
	})
	check(err)
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer closeCancel()
		check(resources.Close(closeCtx))
	})
	check(resources.CheckAccess(ctx))

	_, err = control.Exec(ctx, `REVOKE INSERT (args) ON app.river_job FROM fulfillment_app`)
	check(err)
	if _, err := prod.PlaceHold(ctx, worker.HoldInput{SKU: "SKU-ATOMIC", Quantity: 4}); err == nil {
		t.Fatal("PlaceHold succeeded without River insert privilege")
	}
	var holdsCount, jobsCount int
	check(control.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.holds), (SELECT count(*) FROM app.river_job)`).Scan(&holdsCount, &jobsCount))
	if holdsCount != 0 || jobsCount != 0 {
		t.Fatalf("failed enqueue left rows: holds=%d jobs=%d", holdsCount, jobsCount)
	}
	_, err = control.Exec(ctx, `GRANT INSERT (args) ON app.river_job TO fulfillment_app`)
	check(err)

	eligible, err := prod.PlaceHold(ctx, worker.HoldInput{SKU: "SKU-RELEASE", Quantity: 2})
	check(err)
	captured, err := prod.PlaceHold(ctx, worker.HoldInput{SKU: "SKU-CAPTURED", Quantity: 5})
	check(err)
	check(prod.CaptureHold(ctx, captured.HoldID))

	inserter, err := enqueue.NewInserter()
	check(err)
	var missingJobID int64
	check(postgres.Transact(ctx, appPool, func(tx pgx.Tx) error {
		ins, insertErr := inserter.InsertTx(ctx, tx, worker.ReleaseHoldArgs{HoldID: uuid.New().String()}, nil)
		if insertErr == nil {
			missingJobID = ins.Job.ID
		}
		return insertErr
	}))

	var workerCfg worker.Config
	workerCfg.Postgres = db.Worker
	workerCfg.MaxWorkers = 2
	runCtx, stopWorker := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Command("").Run(runCtx, workerCfg) }()
	stop := sync.OnceFunc(func() {
		stopWorker()
		if runErr := <-done; runErr != nil {
			t.Errorf("hold worker exit: %v", runErr)
		}
	})
	t.Cleanup(stop)

	eligibleJob := awaitJobState(t, ctx, control, eligible.JobID, "completed")
	if eligibleJob.attempt != 1 {
		t.Fatalf("eligible job attempt = %d, want 1", eligibleJob.attempt)
	}
	eligibleHold := loadHold(t, ctx, control, eligible.HoldID)
	if eligibleHold.status != worker.StatusReleased || eligibleHold.releaseCount != 1 || !eligibleHold.released {
		t.Fatalf("eligible hold = %+v, want released once", eligibleHold)
	}
	if err := prod.CaptureHold(ctx, eligible.HoldID); !errors.Is(err, worker.ErrHoldIneligible) {
		t.Fatalf("CaptureHold on released hold = %v, want ErrHoldIneligible", err)
	}
	if err := prod.CaptureHold(ctx, uuid.New().String()); !errors.Is(err, worker.ErrHoldNotFound) {
		t.Fatalf("CaptureHold on missing hold = %v, want ErrHoldNotFound", err)
	}
	if _, err := prod.PlaceHold(ctx, worker.HoldInput{SKU: "", Quantity: 1}); !errors.Is(err, worker.ErrInvalidHold) {
		t.Fatalf("PlaceHold with empty SKU = %v, want ErrInvalidHold", err)
	}

	var duplicateJobID int64
	check(postgres.Transact(ctx, appPool, func(tx pgx.Tx) error {
		ins, insertErr := inserter.InsertTx(ctx, tx, worker.ReleaseHoldArgs{HoldID: eligible.HoldID}, nil)
		if insertErr == nil {
			duplicateJobID = ins.Job.ID
		}
		return insertErr
	}))
	awaitJobState(t, ctx, control, duplicateJobID, "completed")
	if repeated := loadHold(t, ctx, control, eligible.HoldID); repeated.status != worker.StatusReleased || repeated.releaseCount != 1 {
		t.Fatalf("duplicate release mutated hold: %+v", repeated)
	}

	awaitJobState(t, ctx, control, captured.JobID, "cancelled")
	capturedHold := loadHold(t, ctx, control, captured.HoldID)
	if capturedHold.status != worker.StatusCaptured || capturedHold.releaseCount != 0 || capturedHold.released {
		t.Fatalf("captured hold = %+v, want captured with zero releases", capturedHold)
	}

	awaitJobState(t, ctx, control, missingJobID, "cancelled")
	stop()

	uncertain, err := prod.PlaceHold(ctx, worker.HoldInput{SKU: "SKU-CONFIRM", Quantity: 1})
	check(err)

	gate := postgrestest.NewGate(t, db.Worker)
	basePool, err := postgres.NewWorkerPool(ctx, worker.Owner, gate.Config)
	check(err)
	poolCfg := basePool.Config()
	basePool.Close()

	socket := make(chan net.Conn, 1)
	var writer atomic.Pointer[pgx.Conn]
	poolCfg.ConnConfig.Tracer = commitTracer(func(conn *pgx.Conn) {
		if writer.CompareAndSwap(conn, nil) {
			gate.Hold()
			socket <- conn.PgConn().Conn()
		}
	})
	gatedPool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	check(err)
	t.Cleanup(gatedPool.Close)
	check(postgrestest.PrepareWriters(ctx, gatedPool, 3))

	type confirmOutcome struct {
		ok  bool
		err error
	}
	logs := oteltest.CaptureLogs(t)
	confirmed := make(chan confirmOutcome, 2)
	reg := jobs.NewRegistry()
	jobs.RegisterLocal(reg, 1,
		func(workCtx context.Context, tx pgx.Tx, args worker.ReleaseHoldArgs) error {
			writer.Store(tx.Conn())
			return worker.ApplyRelease(workCtx, tx, args)
		},
		func(confirmCtx context.Context, tx pgx.Tx, args worker.ReleaseHoldArgs) (bool, error) {
			ok, confirmErr := worker.ConfirmRelease(confirmCtx, tx, args)
			confirmed <- confirmOutcome{ok: ok, err: confirmErr}
			return ok, confirmErr
		},
	)
	check(reg.Validate())

	confirmCtx, stopConfirm := context.WithCancel(ctx)
	confirmDone := make(chan error, 1)
	go func() { confirmDone <- jobs.Run(confirmCtx, gatedPool, reg) }()
	stopConfirmed := sync.OnceFunc(func() {
		stopConfirm()
		if runErr := <-confirmDone; runErr != nil {
			t.Errorf("confirm worker exit: %v", runErr)
		}
	})
	t.Cleanup(stopConfirmed)
	t.Cleanup(gate.Release)

	select {
	case clientConn := <-socket:
		gate.Wait(t)
		awaitJobState(t, ctx, control, uncertain.JobID, "completed")
		check(clientConn.Close())
		gate.Release()
	case <-time.After(10 * time.Second):
		t.Fatal("local release transaction did not reach commit")
	}

	var outcome confirmOutcome
	select {
	case outcome = <-confirmed:
	case <-time.After(10 * time.Second):
		t.Fatal("commit confirmation did not run")
	}

	stopConfirmed()

	if !outcome.ok || outcome.err != nil {
		t.Fatalf("ConfirmRelease() = (%t, %v), want (true, nil)", outcome.ok, outcome.err)
	}
	if len(confirmed) != 0 {
		t.Fatalf("unexpected extra confirmation calls: %d", len(confirmed))
	}
	logOutput := logs.String()
	if !strings.Contains(logOutput, `"outcome":"success"`) || strings.Contains(logOutput, "job_commit_unknown") {
		t.Fatalf("expected confirmed success attempt log without job_commit_unknown, got:\n%s", logOutput)
	}

	uncertainJob := awaitJobState(t, ctx, control, uncertain.JobID, "completed")
	if uncertainJob.attempt != 1 {
		t.Fatalf("confirmed job attempt = %d, want 1", uncertainJob.attempt)
	}
	uncertainHold := loadHold(t, ctx, control, uncertain.HoldID)
	if uncertainHold.status != worker.StatusReleased || uncertainHold.releaseCount != 1 || !uncertainHold.released {
		t.Fatalf("confirmed hold = %+v, want released once", uncertainHold)
	}
	t.Logf("Hold %s released once via River job %d; captured hold %s cancelled; uncertain commit confirmed",
		eligible.HoldID, eligible.JobID, captured.HoldID)
}
