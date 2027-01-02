package exportworker_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/exports/exportjob"
	"example.com/backend/internal/platform/exports/exportworker"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type otherArgs struct{}

func (otherArgs) Kind() string { return "other_work" }

func testWorkers(t *testing.T) exportworker.Workers[string] {
	t.Helper()
	return exportworker.Workers[string]{
		Pool: postgrestest.ClosedPool(t),
		Profile: exportjob.Profile[string]{
			Queue: "statements", IntentVersion: 1, MaxResultBytes: 1024, ResultTTL: time.Hour,
			Validate: func(s string) bool { return s != "" },
		},
		Snapshot: func(context.Context, exportjob.Actor, string, io.Writer) (time.Time, error) {
			return time.Now(), nil
		},
		LockPermission: func(context.Context, pgx.Tx, exportjob.Actor, string) (bool, error) {
			return true, nil
		},
	}
}

func TestWorkersRegisterAndMaintain(t *testing.T) {
	base := testWorkers(t)
	pool, profile := base.Pool, base.Profile

	if err := base.Register(nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil registry = %v, want ErrRegistry", err)
	}
	if exportworker.PostgresSnapshot[string](nil, func(context.Context, pgx.Tx, exportjob.Actor, string, io.Writer) error { return nil }) != nil ||
		exportworker.PostgresSnapshot[string](pool, nil) != nil ||
		exportworker.CSV[string](nil) != nil {
		t.Fatal("snapshot helpers accepted nil dependency")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*exportworker.Workers[string])
	}{
		{"nil_pool", func(w *exportworker.Workers[string]) { w.Pool = nil }},
		{"invalid_profile", func(w *exportworker.Workers[string]) { w.Profile = exportjob.Profile[string]{} }},
		{"nil_snapshot", func(w *exportworker.Workers[string]) { w.Snapshot = nil }},
		{"nil_lock_permission", func(w *exportworker.Workers[string]) { w.LockPermission = nil }},
		{"negative_concurrency", func(w *exportworker.Workers[string]) { w.Concurrency = -1 }},
		{"negative_batch_size", func(w *exportworker.Workers[string]) { w.BatchSize = -1 }},
		{"subsecond_every", func(w *exportworker.Workers[string]) { w.Every = 500 * time.Millisecond }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := base
			tc.mutate(&w)
			if err := w.Register(jobs.NewRegistry()); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Register = %v, want ErrRegistry", err)
			}
		})
	}

	r := jobs.NewRegistry()
	if err := base.Register(r); err != nil {
		t.Fatalf("Register = %v", err)
	}
	if err := r.Validate(); err != nil {
		t.Fatalf("Validate = %v", err)
	}
	minInterval := base
	minInterval.Concurrency = 1
	minInterval.BatchSize = 1
	minInterval.Every = time.Second
	rMin := jobs.NewRegistry()
	if err := minInterval.Register(rMin); err != nil {
		t.Fatalf("Register(Every=1s) = %v", err)
	}
	if err := rMin.Validate(); err != nil {
		t.Fatalf("Validate(Every=1s) = %v", err)
	}
	r.SetStopBudget(time.Second, 1100*time.Millisecond)
	if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("short confirmation reserve: %v", err)
	}

	newLeader := func() *jobs.Registry {
		reg := jobs.NewRegistry()
		jobs.Register(reg, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
		return reg
	}
	other := newLeader()
	exportworker.Workers[string]{Profile: profile}.Maintain(other)
	if err := other.Validate(); err != nil {
		t.Fatalf("valid Maintain = %v", err)
	}
	for _, tc := range []struct {
		name  string
		setup func(*jobs.Registry)
	}{
		{"malformed_queue", func(reg *jobs.Registry) {
			bad := profile
			bad.Queue = "reports.daily"
			exportworker.Workers[string]{Profile: bad}.Maintain(reg)
		}},
		{"conflicting_generate", func(reg *jobs.Registry) {
			jobs.DeclareKind[exportjob.GenerateArgs](reg, "other_queue")
			exportworker.Workers[string]{Profile: profile}.Maintain(reg)
		}},
		{"conflicting_reconcile", func(reg *jobs.Registry) {
			jobs.DeclareKind[exportjob.ReconcileArgs](reg, "other_queue")
			exportworker.Workers[string]{Profile: profile}.Maintain(reg)
		}},
		{"subsecond_interval", func(reg *jobs.Registry) {
			exportworker.Workers[string]{Profile: profile, Every: 500 * time.Millisecond}.Maintain(reg)
		}},
		{"empty_queue", func(reg *jobs.Registry) {
			exportworker.Workers[string]{}.Maintain(reg)
		}},
	} {
		t.Run("maintain/"+tc.name, func(t *testing.T) {
			reg := newLeader()
			tc.setup(reg)
			if err := reg.Validate(); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Maintain(%s) = %v, want ErrRegistry", tc.name, err)
			}
		})
	}
}

func TestWorkersFailClosedOnInvalidConfig(t *testing.T) {
	valid := testWorkers(t)
	pool, profile := valid.Pool, valid.Profile

	for _, tc := range []struct {
		name string
		w    exportworker.Workers[string]
	}{
		{"nil_pool", exportworker.Workers[string]{Profile: profile}},
		{"missing_profile", exportworker.Workers[string]{Pool: pool}},
		{"negative_batch_size", exportworker.Workers[string]{Pool: pool, Profile: profile, BatchSize: -1}},
	} {
		if err := tc.w.Reconcile(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("Reconcile(%s) = %v, want ErrTarget", tc.name, err)
		}
	}
	if err := valid.Reconcile(t.Context(), nil); err == nil || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Reconcile(valid on closed pool) = %v, want pool error", err)
	}
	withBatch := valid
	withBatch.BatchSize = 1
	if err := withBatch.Reconcile(t.Context(), nil); err == nil || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Reconcile(batch=1 on closed pool) = %v, want pool error", err)
	}

	job := &river.Job[exportjob.GenerateArgs]{
		JobRow: &rivertype.JobRow{ID: 1, Queue: profile.Queue, Attempt: 1, State: rivertype.JobStateRunning},
		Args:   exportjob.GenerateArgs{ExportID: "019a0000-0000-7000-8000-000000000001"},
	}
	target := exportworker.ExhaustedAttempt{
		Owner:    exportjob.Actor{TenantID: "019a0000-0000-7000-8000-000000000002", UserID: "019a0000-0000-7000-8000-000000000003"},
		ExportID: job.Args.ExportID, JobID: job.ID, Attempt: job.Attempt,
	}
	approve := func(context.Context, pgx.Tx, string) error { return nil }
	if err := valid.RetryExhausted(t.Context(), target, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing snapshot approval: %v", err)
	}
	for _, incomplete := range []exportworker.ExhaustedAttempt{
		{Owner: exportjob.Actor{UserID: target.Owner.UserID}, ExportID: target.ExportID, JobID: target.JobID, Attempt: target.Attempt},
		{Owner: exportjob.Actor{TenantID: target.Owner.TenantID}, ExportID: target.ExportID, JobID: target.JobID, Attempt: target.Attempt},
		{Owner: target.Owner, JobID: target.JobID, Attempt: target.Attempt},
		{Owner: target.Owner, ExportID: target.ExportID, JobID: target.JobID},
		{Owner: target.Owner, ExportID: target.ExportID, Attempt: target.Attempt},
	} {
		if err := valid.RetryExhausted(t.Context(), incomplete, approve); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("incomplete retry target %+v: %v", incomplete, err)
		}
	}
	noAccess := valid
	noAccess.LockPermission = nil
	for _, tc := range []struct {
		name string
		w    exportworker.Workers[string]
	}{
		{"nil_pool", exportworker.Workers[string]{Profile: profile, LockPermission: valid.LockPermission}},
		{"missing_profile", exportworker.Workers[string]{Pool: pool, LockPermission: valid.LockPermission}},
		{"nil_lock_permission", noAccess},
	} {
		if err := tc.w.RetryExhausted(t.Context(), target, approve); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("RetryExhausted(%s) = %v, want ErrTarget", tc.name, err)
		}
	}
	if err := valid.RetryExhausted(t.Context(), target, approve); err == nil || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("RetryExhausted(valid on closed pool) = %v, want pool error", err)
	}
	for _, tc := range []struct {
		name string
		w    exportworker.Workers[string]
		job  *river.Job[exportjob.GenerateArgs]
	}{
		{"nil_pool", exportworker.Workers[string]{Profile: profile, Snapshot: valid.Snapshot, LockPermission: valid.LockPermission}, job},
		{"missing_profile", exportworker.Workers[string]{Pool: pool, Snapshot: valid.Snapshot, LockPermission: valid.LockPermission}, job},
		{"nil_snapshot", exportworker.Workers[string]{Pool: pool, Profile: profile, LockPermission: valid.LockPermission}, job},
		{"nil_lock_permission", noAccess, job},
		{"nil_job", valid, nil},
		{"nil_job_row", valid, &river.Job[exportjob.GenerateArgs]{Args: job.Args}},
	} {
		if err := tc.w.Generate(t.Context(), tc.job); !errors.Is(err, postgres.ErrTarget) {
			t.Errorf("Generate(%s) = %v, want ErrTarget", tc.name, err)
		}
	}
	if err := valid.Generate(t.Context(), job); err == nil || errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Generate(valid on closed pool) = %v, want pool error", err)
	}
}
