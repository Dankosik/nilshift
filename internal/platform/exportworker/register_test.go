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

	"example.com/backend/internal/platform/exportjob"
	"example.com/backend/internal/platform/exportworker"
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

func assertRegistryPassed(t *testing.T, err error) {
	t.Helper()
	if err == nil || errors.Is(err, jobs.ErrRegistry) || errors.Is(err, jobs.ErrUnknownKind) ||
		jobs.StartupReason(err) != "job_startup_failed" {
		t.Fatalf("Run = %v (reason=%q), want startup failure after registry validation", err, jobs.StartupReason(err))
	}
}

func TestWorkersRegisterAndMaintain(t *testing.T) {
	base := testWorkers(t)
	pool, profile := base.Pool, base.Profile

	if err := base.Register(nil); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil registry = %v, want %v", err, jobs.ErrRegistry)
	}
	if exportworker.PostgresSnapshot[string](nil, func(context.Context, pgx.Tx, exportjob.Actor, string, io.Writer) error { return nil }) != nil {
		t.Fatal("PostgresSnapshot accepted nil pool")
	}
	if exportworker.PostgresSnapshot[string](pool, nil) != nil {
		t.Fatal("PostgresSnapshot accepted nil writer")
	}
	if exportworker.CSV[string](nil) != nil {
		t.Fatal("CSV accepted nil writer")
	}

	for _, tc := range []struct {
		name   string
		mutate func(*exportworker.Workers[string])
	}{
		{"nil_pool", func(w *exportworker.Workers[string]) { w.Pool = nil }},
		{"invalid_profile", func(w *exportworker.Workers[string]) { w.Profile = exportjob.Profile[string]{} }},
		{"missing_intent_version", func(w *exportworker.Workers[string]) { w.Profile.IntentVersion = 0 }},
		{"missing_result_limit", func(w *exportworker.Workers[string]) { w.Profile.MaxResultBytes = 0 }},
		{"nil_snapshot", func(w *exportworker.Workers[string]) { w.Snapshot = nil }},
		{"nil_postgres_snapshot", func(w *exportworker.Workers[string]) {
			w.Snapshot = exportworker.PostgresSnapshot[string](pool, exportworker.CSV[string](nil))
		}},
		{"nil_lock_permission", func(w *exportworker.Workers[string]) { w.LockPermission = nil }},
		{"negative_concurrency", func(w *exportworker.Workers[string]) { w.Concurrency = -1 }},
		{"negative_batch_size", func(w *exportworker.Workers[string]) { w.BatchSize = -1 }},
		{"subsecond_every", func(w *exportworker.Workers[string]) { w.Every = 500 * time.Millisecond }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := base
			tc.mutate(&w)
			if err := w.Register(jobs.NewRegistry()); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("Register = %v, want %v", err, jobs.ErrRegistry)
			}
		})
	}

	t.Run("zero_defaults_pass_validation", func(t *testing.T) {
		r := jobs.NewRegistry()
		if err := base.Register(r); err != nil {
			t.Fatalf("Register = %v", err)
		}
		assertRegistryPassed(t, jobs.Run(t.Context(), pool, r))
	})

	t.Run("reserve_for_commit_confirmation", func(t *testing.T) {
		r := jobs.NewRegistry()
		if err := base.Register(r); err != nil {
			t.Fatal(err)
		}
		r.SetStopBudget(time.Second, 1100*time.Millisecond)
		if err := r.Validate(); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("short confirmation reserve: %v", err)
		}
	})

	t.Run("maintain_on_other_leader", func(t *testing.T) {
		newLeader := func() *jobs.Registry {
			r := jobs.NewRegistry()
			jobs.Register(r, "other", 1, river.WorkFunc(func(context.Context, *river.Job[otherArgs]) error { return nil }))
			return r
		}
		other := newLeader()
		exportworker.Workers[string]{Profile: profile}.Maintain(other)
		assertRegistryPassed(t, jobs.Run(t.Context(), pool, other))

		malformed := newLeader()
		badQueue := profile
		badQueue.Queue = "reports.daily"
		exportworker.Workers[string]{Profile: badQueue}.Maintain(malformed)
		if err := malformed.Validate(); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("malformed maintenance queue: %v", err)
		}

		wrongGen := newLeader()
		jobs.DeclareKind[exportjob.GenerateArgs](wrongGen, "other_queue")
		exportworker.Workers[string]{Profile: profile}.Maintain(wrongGen)
		if err := jobs.Run(t.Context(), pool, wrongGen); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting GenerateArgs queue = %v, want %v", err, jobs.ErrRegistry)
		}

		wrongRec := newLeader()
		jobs.DeclareKind[exportjob.ReconcileArgs](wrongRec, "other_queue")
		exportworker.Workers[string]{Profile: profile}.Maintain(wrongRec)
		if err := jobs.Run(t.Context(), pool, wrongRec); !errors.Is(err, jobs.ErrRegistry) {
			t.Fatalf("conflicting ReconcileArgs queue = %v, want %v", err, jobs.ErrRegistry)
		}

		for _, tc := range []struct {
			name string
			w    exportworker.Workers[string]
		}{
			{"subsecond_interval", exportworker.Workers[string]{Profile: profile, Every: 500 * time.Millisecond}},
			{"empty_queue", exportworker.Workers[string]{}},
			{"negative_interval", exportworker.Workers[string]{Profile: profile, Every: -time.Second}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newLeader()
				tc.w.Maintain(r)
				if err := jobs.Run(t.Context(), pool, r); !errors.Is(err, jobs.ErrRegistry) {
					t.Fatalf("Maintain = %v, want %v", err, jobs.ErrRegistry)
				}
			})
		}
	})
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
		t.Run("reconcile_"+tc.name, func(t *testing.T) {
			if err := tc.w.Reconcile(t.Context(), nil); !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("Reconcile = %v, want %v", err, postgres.ErrTarget)
			}
		})
	}

	job := &river.Job[exportjob.GenerateArgs]{
		JobRow: &rivertype.JobRow{ID: 1, Queue: profile.Queue, Attempt: 1, State: rivertype.JobStateRunning},
		Args:   exportjob.GenerateArgs{ExportID: "019a0000-0000-7000-8000-000000000001"},
	}
	target := exportworker.ExhaustedAttempt{
		Owner:    exportjob.Actor{TenantID: "019a0000-0000-7000-8000-000000000002", UserID: "019a0000-0000-7000-8000-000000000003"},
		ExportID: job.Args.ExportID, JobID: job.ID, Attempt: job.Attempt,
	}
	if err := valid.RetryExhausted(t.Context(), target, nil); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing snapshot approval: %v", err)
	}
	approve := func(context.Context, pgx.Tx, string) error { return nil }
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
	if err := noAccess.RetryExhausted(t.Context(), target, approve); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("missing permission check: %v", err)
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
		t.Run("generate_"+tc.name, func(t *testing.T) {
			if err := tc.w.Generate(t.Context(), tc.job); !errors.Is(err, postgres.ErrTarget) {
				t.Fatalf("Generate = %v, want %v", err, postgres.ErrTarget)
			}
		})
	}
}
